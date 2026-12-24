package com.wind.tianshu.core.protocol;

import org.jspecify.annotations.NullMarked;

import java.util.Map;

/**
 * Worker 与管理端共用的传输层请求鉴权扩展点（SPI）。
 *
 * <p>职责与安全边界：
 * <ul>
 *   <li>客户端通过 {@link #apply(Map)} 为每次请求动态写入凭证（如静态 Token、HMAC 签名或短期令牌），
 *       服务端在反序列化业务载荷前通过 {@link #verify(Map)} 完成鉴权拦截；</li>
 *   <li>实现类会被多个并发请求同时调用，必须保证无锁或线程安全；</li>
 *   <li>内置 {@link Noop} 仅适用于已具备 K8s NetworkPolicy 或 VPC 隔离的可信内网环境，跨网或公网暴露时必须注入自定义鉴权实现。</li>
 * </ul>
 */
@NullMarked
public interface WindTransportAuthenticator {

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

        @Override
        public void apply(Map<String, String> headers) {
            // 内网模式没有需要写入的凭证。
        }

        @Override
        public boolean verify(Map<String, String> headers) {
            return true;
        }
    }
}
