package com.wind.tianshu.server.domain.enums;

/**
 * 一次执行尝试的结果。
 *
 * @author wuxp
 * @since 2026-12-23
 */
public enum AttemptOutcome {

    SUCCEEDED,

    FAILED,

    /**
     * 结果未知：租约到期前没有收到回报，或 Worker 未收到领取响应而被收回。
     */
    LOST,

    CANCELLED
}
