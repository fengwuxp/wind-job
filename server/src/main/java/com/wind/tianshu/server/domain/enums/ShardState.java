package com.wind.tianshu.server.domain.enums;

/**
 * 分片状态。
 *
 * @author wuxp
 * @since 2026-12-23
 */
public enum ShardState {

    /**
     * 等待领取；{@code availableAt} 之前不可领取（重试退避）。
     */
    PENDING,

    /**
     * 已被某个 Worker 领取，持有租约。
     */
    RUNNING,

    SUCCEEDED,

    FAILED,

    CANCELLED;

    /**
     * @return 是否为终态
     */
    public boolean isTerminal() {
        return this == SUCCEEDED || this == FAILED || this == CANCELLED;
    }
}
