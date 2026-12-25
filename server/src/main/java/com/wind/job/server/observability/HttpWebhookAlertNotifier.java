package com.wind.job.server.observability;

import com.wind.job.server.spi.JobAlertEvent;
import com.wind.job.server.spi.WindJobAlertNotifier;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.json.JsonMapper;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.InetAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * 内置的 HTTP JSON Webhook 异常终态告警通知器，支持可选 HMAC-SHA256 请求体签名。
 *
 * <p>每次投递发送 {@code POST} JSON 请求，携带 {@code X-Wind-Job-Event} 与 {@code X-Wind-Job-Event-Id} 请求头；
 * 配置密钥时额外携带 {@code X-Wind-Job-Signature: sha256=<hex>}。请求总时长（含响应头与响应体排空）受硬截止时间约束，
 * 超时立即取消底层交换。为避免泄露 Webhook 路径或查询串中的令牌，异常摘要与 {@link #toString()} 仅输出脱敏后的 {@code scheme://host[:port]}。
 */
@NullMarked
public final class HttpWebhookAlertNotifier implements WindJobAlertNotifier, AutoCloseable {

    private static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(3);
    private static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(5);
    private static final String HMAC_ALGORITHM = "HmacSHA256";
    private static final Set<String> BLOCKED_METADATA_HOSTS = Set.of(
            "metadata.google.internal",
            "metadata.google.internal.",
            "metadata.goog",
            "metadata.goog.",
            "metadata"
    );
    private static final byte[] AWS_IPV6_IMDS = new byte[]{
            (byte) 0xfd, 0x00, 0x0e, (byte) 0xc2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x02, 0x54
    };

    private final URI webhookUrl;
    private final String redactedEndpoint;
    private final byte @Nullable [] secretBytes;
    private final JsonMapper mapper;
    private final Duration requestTimeout;
    private final HttpClient client;

    /**
     * 使用默认连接超时（3 秒）与单次投递总超时（5 秒）创建 Webhook 告警通知器。
     *
     * @param webhookUrl 接收 POST JSON 载荷的 HTTP(S) 地址
     * @param secret     可选的 HMAC-SHA256 签名密钥，为空时不附加签名头
     * @param mapper     JSON 序列化器
     * @throws IllegalArgumentException Webhook 地址或签名密钥格式不合法
     */
    public HttpWebhookAlertNotifier(URI webhookUrl, @Nullable String secret, JsonMapper mapper) {
        this(webhookUrl, secret, mapper, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT);
    }

    /**
     * 使用指定连接超时与单次投递总超时创建 Webhook 告警通知器。
     *
     * @param webhookUrl     接收 POST JSON 载荷的 HTTP(S) 地址
     * @param secret         可选的 HMAC-SHA256 签名密钥，为空时不附加签名头
     * @param mapper         JSON 序列化器
     * @param connectTimeout TCP/TLS 建连超时（必须为正数）
     * @param requestTimeout 含响应头与响应体排空在内的单次投递总超时（必须至少 1 毫秒）
     * @throws IllegalArgumentException Webhook 地址、签名密钥或超时参数不合法
     */
    public HttpWebhookAlertNotifier(URI webhookUrl, @Nullable String secret, JsonMapper mapper,
                                    Duration connectTimeout, Duration requestTimeout) {
        validateWebhookUrl(webhookUrl);
        if (secret != null) {
            validateWebhookSecret(secret);
        }
        if (connectTimeout.isNegative() || connectTimeout.isZero()
                || requestTimeout.isNegative() || requestTimeout.toMillis() < 1) {
            throw new IllegalArgumentException("Webhook 连接与请求超时必须至少为 1 毫秒");
        }
        this.webhookUrl = webhookUrl;
        this.redactedEndpoint = redactEndpoint(webhookUrl);
        this.secretBytes = secret == null ? null : secret.getBytes(StandardCharsets.UTF_8);
        this.mapper = mapper;
        this.requestTimeout = requestTimeout;
        this.client = HttpClient.newBuilder()
                .connectTimeout(connectTimeout)
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }

    /**
     * 校验 Webhook URI 必须为不含内嵌账号或锚点的有效 HTTP(S) 地址，并拦截云环境链路本地元数据、多播及未指定地址。
     *
     * @param url 待校验的 URI
     * @throws IllegalArgumentException 协议、主机、端口、用户信息、锚点或受保护元数据地址非法
     */
    public static void validateWebhookUrl(URI url) {
        String scheme = url.getScheme();
        boolean http = "http".equalsIgnoreCase(scheme) || "https".equalsIgnoreCase(scheme);
        String host = url.getHost();
        int port = url.getPort();
        if (!http || host == null || host.isBlank() || port == 0 || port > 65535) {
            throw new IllegalArgumentException("alertWebhookUrl 必须为包含有效主机与端口的 HTTP(S) 地址");
        }
        if (url.getRawUserInfo() != null || url.getRawFragment() != null) {
            throw new IllegalArgumentException("alertWebhookUrl 禁止包含内嵌账号信息或锚点片段");
        }
        String normalizedHost = host.startsWith("[") && host.endsWith("]")
                ? host.substring(1, host.length() - 1)
                : host;
        if (BLOCKED_METADATA_HOSTS.contains(normalizedHost.toLowerCase(Locale.ROOT))) {
            throw new IllegalArgumentException("alertWebhookUrl 禁止指向云主机元数据域名");
        }
        try {
            InetAddress literal = InetAddress.ofLiteral(normalizedHost);
            byte[] raw = literal.getAddress();
            boolean aliyunImds = raw.length == 4
                    && (raw[0] & 0xff) == 100 && (raw[1] & 0xff) == 100
                    && (raw[2] & 0xff) == 100 && (raw[3] & 0xff) == 200;
            if (literal.isAnyLocalAddress() || literal.isLinkLocalAddress() || literal.isMulticastAddress()
                    || aliyunImds || Arrays.equals(raw, AWS_IPV6_IMDS)) {
                throw new IllegalArgumentException("alertWebhookUrl 禁止指向链路本地、未指定或云元数据地址");
            }
        } catch (IllegalArgumentException literalCheck) {
            if (literalCheck.getMessage() != null && literalCheck.getMessage().startsWith("alertWebhookUrl")) {
                throw literalCheck;
            }
            // 普通域名非 IP 字面量，无需在此触发阻塞 DNS 解析。
        }
    }

    /**
     * 校验 Webhook 签名密钥非空白、无首尾空格且不含控制字符（防止密钥文件末尾换行符导致验签失败）。
     *
     * @param secret 待校验的签名密钥
     * @throws IllegalArgumentException 密钥为空白、含首尾空白或含控制字符
     */
    public static void validateWebhookSecret(String secret) {
        if (secret.isBlank() || !secret.equals(secret.trim())) {
            throw new IllegalArgumentException("alertWebhookSecret 不能为空白或包含首尾空格");
        }
        for (int i = 0; i < secret.length(); i++) {
            char ch = secret.charAt(i);
            if (ch < 0x20 || ch == 0x7f) {
                throw new IllegalArgumentException("alertWebhookSecret 不能包含控制字符或换行符");
            }
        }
    }

    @Override
    public void notify(JobAlertEvent event) throws Exception {
        byte[] body = mapper.writeValueAsBytes(event);
        HttpRequest.Builder builder = HttpRequest.newBuilder(webhookUrl)
                .timeout(requestTimeout)
                .header("Content-Type", "application/json; charset=utf-8")
                .header("User-Agent", "wind-job-server/2")
                .header("X-Wind-Job-Event", event.type().name())
                .header("X-Wind-Job-Event-Id", event.eventId());
        if (secretBytes != null) {
            builder.header("X-Wind-Job-Signature", "sha256=" + sign(body, secretBytes));
        }
        CompletableFuture<HttpResponse<Void>> exchange = client.sendAsync(
                builder.POST(HttpRequest.BodyPublishers.ofByteArray(body)).build(),
                HttpResponse.BodyHandlers.discarding());
        HttpResponse<Void> response = awaitExchange(exchange);
        int status = response.statusCode();
        if (status < 200 || status >= 300) {
            throw new AlertDeliveryException("HTTP_" + status + " (" + redactedEndpoint + ")");
        }
    }

    private HttpResponse<Void> awaitExchange(CompletableFuture<HttpResponse<Void>> exchange) throws Exception {
        try {
            return exchange.get(requestTimeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException timeout) {
            exchange.cancel(true);
            throw new AlertDeliveryException("TIMEOUT (" + redactedEndpoint + ")", timeout);
        } catch (InterruptedException interrupted) {
            exchange.cancel(true);
            Thread.currentThread().interrupt();
            throw new AlertDeliveryException("INTERRUPTED (" + redactedEndpoint + ")", interrupted);
        } catch (ExecutionException failed) {
            Throwable cause = failed.getCause();
            if (cause instanceof Error error) {
                throw error;
            }
            String causeType = cause == null ? ExecutionException.class.getSimpleName() : cause.getClass().getSimpleName();
            throw new AlertDeliveryException(causeType + " (" + redactedEndpoint + ")", failed);
        }
    }

    @Override
    public void close() {
        // 立即中止残留在途选择器与连接，避免 JDK HttpClient#close 长时间等待未结束响应流。
        client.shutdownNow();
    }

    @Override
    public String toString() {
        return "HttpWebhookAlertNotifier[endpoint=" + redactedEndpoint + ", signed=" + (secretBytes != null) + "]";
    }

    private static String sign(byte[] payload, byte[] secret) throws GeneralSecurityException {
        Mac mac = Mac.getInstance(HMAC_ALGORITHM);
        mac.init(new SecretKeySpec(secret, HMAC_ALGORITHM));
        return HexFormat.of().formatHex(mac.doFinal(payload));
    }

    private static String redactEndpoint(URI url) {
        String scheme = url.getScheme().toLowerCase(Locale.ROOT);
        String port = url.getPort() > 0 ? ":" + url.getPort() : "";
        return scheme + "://" + url.getHost() + port;
    }
}
