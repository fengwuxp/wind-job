package com.wind.tianshu.core.protocol;

import org.jspecify.annotations.NullMarked;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Map;

/**
 * Worker 与管理端共用的传输层请求鉴权扩展点（SPI）。
 *
 * <p>职责与安全边界：
 * <ul>
 *   <li>客户端通过 {@link #apply(Map)} 为每次请求动态写入凭证（如静态 Token、HMAC 签名或短期令牌），
 *       服务端在反序列化业务载荷前通过 {@link #verify(Map)} 完成鉴权拦截；</li>
 *   <li>实现类会被多个并发请求同时调用，必须保证无锁或线程安全；</li>
 *   <li>内置 {@link Noop} 仅适用于已具备 K8s NetworkPolicy 或 VPC 隔离的可信内网环境；需要开箱即用的静态凭证保护时可使用 {@link #bearerToken(String)}。</li>
 * </ul>
 */
@NullMarked
public interface WindTransportAuthenticator {

    /**
     * 返回不写入凭证且放行所有请求的内网默认实现。
     *
     * @return 无鉴权实现
     */
    static WindTransportAuthenticator noop() {
        return Noop.INSTANCE;
    }

    /**
     * 创建使用 {@code Authorization: Bearer <token>} 的共享令牌鉴权器。
     *
     * @param token 非空、无空格的可见 ASCII 令牌，不含 Bearer 前缀
     * @return 线程安全的 Bearer Token 鉴权实现
     * @throws IllegalArgumentException 令牌为空或不能由 HTTP 客户端原样发送
     */
    static WindTransportAuthenticator bearerToken(String token) {
        return new BearerToken(token);
    }

    /**
     * 在发送前写入本次请求使用的凭证。
     *
     * @param headers 请求独占的可写头字段，方法返回后不得持有
     */
    void apply(Map<String, String> headers);

    /**
     * 在解析业务载荷之前验证凭证。
     *
     * @param headers HTTP 请求头，键名不区分大小写
     * @return 仅凭证被接受时为 true
     */
    boolean verify(Map<String, String> headers);

    /**
     * 只适用于已由网络隔离保护的可信部署，不发送凭证并放行请求。
     */
    final class Noop implements WindTransportAuthenticator {

        private static final Noop INSTANCE = new Noop();

        @Override
        public void apply(Map<String, String> headers) {
            // 内网模式没有需要写入的凭证。
        }

        @Override
        public boolean verify(Map<String, String> headers) {
            return true;
        }
    }

    /**
     * 认证方案名忽略大小写，令牌按原始字节精确比较。管理端和 Worker 共用凭证，不区分用户权限。
     */
    final class BearerToken implements WindTransportAuthenticator {

        private static final String HEADER_NAME = "Authorization";
        private static final String PREFIX = "Bearer ";

        private final String headerValue;
        private final byte[] expectedBytes;

        private BearerToken(String token) {
            if (token.isEmpty() || token.chars().anyMatch(c -> c < '!' || c > '~')) {
                throw new IllegalArgumentException("authToken 必须为不含空格的非空可见 ASCII 字符串");
            }
            this.headerValue = PREFIX + token;
            this.expectedBytes = token.getBytes(StandardCharsets.US_ASCII);
        }

        @Override
        public void apply(Map<String, String> headers) {
            headers.put(HEADER_NAME, headerValue);
        }

        @Override
        public boolean verify(Map<String, String> headers) {
            String actual = headers.get(HEADER_NAME);
            if (actual == null) {
                for (Map.Entry<String, String> entry : headers.entrySet()) {
                    if (HEADER_NAME.equalsIgnoreCase(entry.getKey())) {
                        actual = entry.getValue();
                        break;
                    }
                }
            }
            if (actual == null || !actual.regionMatches(true, 0, PREFIX, 0, PREFIX.length())) {
                return false;
            }
            byte[] supplied = actual.substring(PREFIX.length()).getBytes(StandardCharsets.UTF_8);
            return MessageDigest.isEqual(expectedBytes, supplied);
        }
    }
}
