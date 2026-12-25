package com.wind.job.core.enums;

/**
 * 单次运行下单个逻辑分片（{@code ShardTask}）的调度推进状态。
 *
 * <p>分片在 {@code availableAt} 到达前或等待退避重试、故障转移期间处于 {@link #PENDING}，被 Worker 领取租约后进入 {@link #RUNNING}；
 * 失败重试与失联改派均在同一逻辑分片上推进 {@code attemptEpoch} 并退回 {@link #PENDING}，直至进入 {@link #SUCCEEDED}、{@link #FAILED} 或 {@link #CANCELLED} 终态。
 */
public enum ShardStatus {

    /**
     * 等待领取，可能尚未到达退避或延迟截止时间。
     */
    PENDING,

    /**
     * 已授予某个 Worker 租约。
     */
    RUNNING,

    /**
     * 分片执行成功。
     */
    SUCCEEDED,

    /**
     * 分片失败且不再自动执行。
     */
    FAILED,

    /**
     * 该分片因取消运行而终止。
     */
    CANCELLED
}
