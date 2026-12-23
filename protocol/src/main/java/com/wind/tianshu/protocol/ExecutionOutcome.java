package com.wind.tianshu.protocol;

/**
 * Worker 回报的执行结果。结果未知（LOST）只由 Server 在租约到期时判定，不由 Worker 回报。
 *
 * @author wuxp
 * @since 2026-12-23
 */
public enum ExecutionOutcome {

    /**
     * 处理器正常返回。
     */
    SUCCEEDED,

    /**
     * 处理器抛出异常。
     */
    FAILED,

    /**
     * 处理器响应取消或超时而退出。
     */
    CANCELLED
}
