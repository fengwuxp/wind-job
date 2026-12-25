package com.wind.job.server.http;

import com.wind.job.core.protocol.WindProtocolException;
import com.wind.job.core.protocol.WindTransportAuthenticator;
import com.wind.job.core.protocol.enums.ProtocolErrorCode;
import com.wind.job.server.ServerOptions;
import com.wind.job.server.clock.WindAuthoritativeClock;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpRequest;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
import java.util.TreeMap;

/**
 * 璇玑控制台三态自适应无状态会话门禁与短期 HMAC-SHA256 票据签发器（零数据库用户表）。
 *
 * <p>三态隔离契约：
 * <ul>
 *   <li><b>可信内网免密态</b>（未配置 {@code WIND_JOB_CONSOLE_USERS} 且主鉴权器为 {@code Noop}）：免登录直入，审计身份从 {@code X-Operator} 或 SSO {@code X-Forwarded-User} 读取；</li>
 *   <li><b>独立控制台账号态</b>（配置 {@code WIND_JOB_CONSOLE_USERS}）：人机凭证分离，通过账号口令校验签发 8 小时 {@code wjcs.<payload>.<sig>} 会话票据；若同时配置主令牌则兼容 Java 管理客户端 Bearer 鉴权，否则管理接口仅放行已登录会话票据；</li>
 *   <li><b>共享令牌门禁态</b>（仅配置主鉴权器）：通过共享令牌加操作人署名登录签发短期会话票据，同样兼容 Java 管理客户端 Bearer 鉴权。</li>
 * </ul>
 * 控制台会话票据严格限定在 {@code /wind-job/api/v1/*} 作用域，绝不放行 {@code /wind-job/worker/v1/*} 与 {@code /metrics}，且已登录票据内的 {@code operator} 强制覆盖客户端请求头以防伪造审计身份。
 */
@NullMarked
final class ConsoleSessionManager {

    static final String SESSION_PATH = ManagementEndpoints.PREFIX + "session";
    static final String LOGIN_PATH = ManagementEndpoints.PREFIX + "session/login";
    static final String TOKEN_PREFIX = "wjcs.";
    private static final String BEARER_PREFIX = "Bearer ";
    private static final String HMAC_ALGORITHM = "HmacSHA256";
    private static final Duration SESSION_TTL = Duration.ofHours(8);

    private final WindTransportAuthenticator primaryAuthenticator;
    private final boolean primaryEnabled;
    private final Map<String, String> consoleUsers;
    private final @Nullable String traceUrlTemplate;
    private final WindAuthoritativeClock clock;
    private final boolean authRequired;
    private final byte[] signingKey;

    ConsoleSessionManager(ServerOptions options, WindTransportAuthenticator primaryAuthenticator,
                          WindAuthoritativeClock clock) {
        this.primaryAuthenticator = primaryAuthenticator;
        this.primaryEnabled = !(primaryAuthenticator instanceof WindTransportAuthenticator.Noop);
        this.consoleUsers = options.consoleUsers();
        this.traceUrlTemplate = options.traceUrlTemplate();
        this.clock = clock;
        this.authRequired = !consoleUsers.isEmpty() || primaryEnabled;
        this.signingKey = deriveSigningKey(consoleUsers, options.authToken());
    }

    /**
     * 探测当前控制台会话要求与请求认证状态（公开端点，未登录亦返回 200 状态描述而非 401）。
     *
     * @param request 当前 HTTP 请求
     * @param headers 归一化后的大小写不敏感请求头映射
     * @return 会话状态视图（{@code traceUrlTemplate} 仅在已认证时返回）
     */
    SessionView inspect(HttpRequest request, Map<String, String> headers) {
        if (!authRequired) {
            String operator = ManagementRequest.resolveHeaderOperator(request, "console");
            return new SessionView(false, false, true, operator, traceUrlTemplate);
        }
        String bearer = extractBearerToken(headers);
        if (bearer != null && bearer.startsWith(TOKEN_PREFIX)) {
            String verifiedOperator = verifySessionToken(bearer);
            if (verifiedOperator != null) {
                return new SessionView(true, !consoleUsers.isEmpty(), true, verifiedOperator, traceUrlTemplate);
            }
            return new SessionView(true, !consoleUsers.isEmpty(), false, null, null);
        }
        if (primaryEnabled && primaryAuthenticator.verify(headers)) {
            String operator = ManagementRequest.resolveHeaderOperator(request, "console");
            return new SessionView(true, !consoleUsers.isEmpty(), true, operator, traceUrlTemplate);
        }
        return new SessionView(true, !consoleUsers.isEmpty(), false, null, null);
    }

    /**
     * 校验控制台登录请求并签发无状态短期会话票据。
     *
     * @param credentials 登录请求体（用户名/操作人署名 + 口令/访问令牌）
     * @return 包含短期会话票据、已认证操作人及过期时间的回执
     */
    LoginResponse login(LoginRequest credentials) {
        String username = credentials.username() == null ? "" : credentials.username().trim();
        String password = credentials.password() == null ? "" : credentials.password();
        validateOperatorName(username);
        if (!authRequired) {
            return issueToken(username);
        }
        if (password.isBlank()) {
            throw new WindProtocolException(ProtocolErrorCode.UNAUTHORIZED, "口令或访问令牌不能为空");
        }
        if (!consoleUsers.isEmpty()) {
            String expected = consoleUsers.get(username);
            if (expected == null || !constantTimeEquals(expected, password)) {
                throw new WindProtocolException(ProtocolErrorCode.UNAUTHORIZED, "账号或口令错误");
            }
            return issueToken(username);
        }
        Map<String, String> probeHeaders = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        probeHeaders.put(HttpHeaderNames.AUTHORIZATION.toString(), BEARER_PREFIX + password.trim());
        if (!primaryAuthenticator.verify(probeHeaders)) {
            throw new WindProtocolException(ProtocolErrorCode.UNAUTHORIZED, "访问令牌无效");
        }
        return issueToken(username);
    }

    /**
     * 校验管理接口请求的认证凭证。返回非空字符串时表示已由控制台会话票据绑定操作人身份；返回 {@code null} 表示由主鉴权器或免密模式放行。
     *
     * @param headers 大小写不敏感的请求头映射
     * @return 会话票据锁定的操作人身份，非会话票据放行时返回 {@code null}
     * @throws WindProtocolException 凭证缺失、过期或签名无效
     */
    @Nullable String authenticateManagement(Map<String, String> headers) {
        String bearer = extractBearerToken(headers);
        if (bearer != null && bearer.startsWith(TOKEN_PREFIX)) {
            String verifiedOperator = verifySessionToken(bearer);
            if (verifiedOperator == null) {
                throw new WindProtocolException(ProtocolErrorCode.UNAUTHORIZED, "控制台会话已过期或无效，请重新登录");
            }
            return verifiedOperator;
        }
        if (!authRequired) {
            return null;
        }
        if (primaryEnabled && primaryAuthenticator.verify(headers)) {
            return null;
        }
        throw new WindProtocolException(ProtocolErrorCode.UNAUTHORIZED, "传输凭证无效或尚未登录");
    }

    private LoginResponse issueToken(String operator) {
        Instant now = clock.now();
        Instant expiresAt = now.plus(SESSION_TTL);
        String payload = operator + "\n" + expiresAt.getEpochSecond();
        String encodedPayload = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(payload.getBytes(StandardCharsets.UTF_8));
        byte[] sig = hmacSha256(encodedPayload.getBytes(StandardCharsets.US_ASCII));
        String encodedSig = Base64.getUrlEncoder().withoutPadding().encodeToString(sig);
        return new LoginResponse(TOKEN_PREFIX + encodedPayload + "." + encodedSig, operator, expiresAt);
    }

    private @Nullable String verifySessionToken(String token) {
        String body = token.substring(TOKEN_PREFIX.length());
        int dot = body.indexOf('.');
        if (dot <= 0 || dot == body.length() - 1 || body.indexOf('.', dot + 1) >= 0) {
            return null;
        }
        String encodedPayload = body.substring(0, dot);
        String encodedSig = body.substring(dot + 1);
        byte[] providedSig;
        byte[] payloadBytes;
        try {
            providedSig = Base64.getUrlDecoder().decode(encodedSig);
            payloadBytes = Base64.getUrlDecoder().decode(encodedPayload);
        } catch (IllegalArgumentException malformed) {
            return null;
        }
        byte[] expectedSig = hmacSha256(encodedPayload.getBytes(StandardCharsets.US_ASCII));
        if (!MessageDigest.isEqual(expectedSig, providedSig)) {
            return null;
        }
        String payload = new String(payloadBytes, StandardCharsets.UTF_8);
        int newline = payload.indexOf('\n');
        if (newline <= 0 || newline == payload.length() - 1 || payload.indexOf('\n', newline + 1) >= 0) {
            return null;
        }
        String operator = payload.substring(0, newline);
        long expiresEpochSecond;
        try {
            expiresEpochSecond = Long.parseLong(payload.substring(newline + 1));
        } catch (NumberFormatException malformed) {
            return null;
        }
        if (clock.now().getEpochSecond() >= expiresEpochSecond) {
            return null;
        }
        return operator;
    }

    private byte[] hmacSha256(byte[] data) {
        try {
            Mac mac = Mac.getInstance(HMAC_ALGORITHM);
            mac.init(new SecretKeySpec(signingKey, HMAC_ALGORITHM));
            return mac.doFinal(data);
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException("运行环境缺少 HmacSHA256", ex);
        }
    }

    private static byte[] deriveSigningKey(Map<String, String> consoleUsers, @Nullable String authToken) {
        if (consoleUsers.isEmpty() && authToken == null) {
            byte[] random = new byte[32];
            new SecureRandom().nextBytes(random);
            return random;
        }
        try {
            MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
            sha256.update("wind-job-console-session-v1\n".getBytes(StandardCharsets.UTF_8));
            TreeMap<String, String> sorted = new TreeMap<>(consoleUsers);
            sorted.forEach((user, secret) -> {
                sha256.update(user.getBytes(StandardCharsets.UTF_8));
                sha256.update((byte) ':');
                sha256.update(secret.getBytes(StandardCharsets.UTF_8));
                sha256.update((byte) '\n');
            });
            if (authToken != null) {
                sha256.update("token:".getBytes(StandardCharsets.UTF_8));
                sha256.update(authToken.getBytes(StandardCharsets.UTF_8));
            }
            return sha256.digest();
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException("运行环境缺少 SHA-256", ex);
        }
    }

    private static boolean constantTimeEquals(String expected, String provided) {
        try {
            MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
            byte[] left = sha256.digest(expected.getBytes(StandardCharsets.UTF_8));
            byte[] right = sha256.digest(provided.getBytes(StandardCharsets.UTF_8));
            return MessageDigest.isEqual(left, right);
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException("运行环境缺少 SHA-256", ex);
        }
    }

    private static void validateOperatorName(String username) {
        if (username.isEmpty() || username.codePointCount(0, username.length()) > 128
                || username.chars().anyMatch(ch -> ch < 0x20 || ch == 0x7f)) {
            throw new IllegalArgumentException("用户名或操作人署名长度需在 1 到 128 字符之间且不含控制字符");
        }
    }

    private static @Nullable String extractBearerToken(Map<String, String> headers) {
        String header = headers.get(HttpHeaderNames.AUTHORIZATION.toString());
        if (header == null || !header.regionMatches(true, 0, BEARER_PREFIX, 0, BEARER_PREFIX.length())) {
            return null;
        }
        String token = header.substring(BEARER_PREFIX.length()).trim();
        return token.isEmpty() ? null : token;
    }

    record LoginRequest(@Nullable String username, @Nullable String password) {
    }

    record LoginResponse(String token, String operator, Instant expiresAt) {
    }

    record SessionView(boolean authRequired, boolean consoleUsersConfigured, boolean authenticated,
                       @Nullable String operator, @Nullable String traceUrlTemplate) {
    }
}
