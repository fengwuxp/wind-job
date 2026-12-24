package com.wind.tianshu.core.protocol.enums;

import org.jspecify.annotations.NullMarked;

/**
 * Worker 通信原语与管理 REST API 共享的标准协议错误码。
 *
 * <p>同一 HTTP 状态码（如 {@code 404} 或 {@code 409}）下可能对应不同的领域恢复动作，
 * 客户端必须依据本枚举而非消息文本决定快速失败、刷新版本、放弃旧代次回报还是触发重注册。
 */
@NullMarked
public enum ProtocolErrorCode {

    /**
     * 请求参数、JSON 格式、标识长度或时间表达式不合法（不可自动重试）。
     */
    INVALID_ARGUMENT(400),

    /**
     * 传输鉴权凭证缺失或校验未通过（首次注册同步快速失败）。
     */
    UNAUTHORIZED(401),

    /**
     * 请求的管理资源或协议路由路径不存在。
     */
    NOT_FOUND(404),

    /**
     * 当前 Worker 节点尚未注册或因长期失联已被清理，客户端收到后应立即重新发起注册并重置心跳序号。
     */
    WORKER_UNREGISTERED(404),

    /**
     * HTTP 请求方法不被目标端点支持。
     */
    METHOD_NOT_ALLOWED(405),

    /**
     * 业务状态冲突（如删除仍有活动运行的作业、重跑尚未结束的运行或无符合条件的重跑目标）。
     */
    CONFLICT(409),

    /**
     * 作业定义乐观锁期望版本（{@code expectedVersion}）与当前服务端版本不一致。
     */
    VERSION_CONFLICT(409),

    /**
     * 分片租约代次（{@code attemptEpoch}）或持有者已失效（已被结算或故障转移改派），Worker 应停止重试该代次回报。
     */
    LEASE_FENCED(409),

    /**
     * HTTP 请求体超过服务端聚合上限（1 MiB）。
     */
    PAYLOAD_TOO_LARGE(413),

    /**
     * 服务端并发请求虚拟线程或长轮询挂起队列达到背压上限，客户端可切换副本后退避重试。
     */
    SERVER_BUSY(503),

    /**
     * 服务端正在优雅停机或底层依赖暂不可用，客户端应切换副本重试。
     */
    UNAVAILABLE(503),

    /**
     * 服务端未预期的内部异常。
     */
    INTERNAL_ERROR(500);

    private final int httpStatus;

    ProtocolErrorCode(int httpStatus) {
        this.httpStatus = httpStatus;
    }

    /**
     * 获取该协议错误码对应的默认 HTTP 状态码。
     *
     * @return 标准 HTTP 状态码
     */
    public int getHttpStatus() {
        return httpStatus;
    }
}
