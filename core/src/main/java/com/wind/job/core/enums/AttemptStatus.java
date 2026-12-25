package com.wind.job.core.enums;

/**
 * 单次分片租约尝试（{@code TaskAttempt}）的客观执行事实状态。
 *
 * <p>每个领取代次（{@code attemptEpoch}）从 {@link #RUNNING} 出发且只收口到唯一终态一次，重试或故障转移始终追加新代次而不覆盖历史记录：
 * <ul>
 *   <li>{@link #FAILED} 与 {@link #TIMED_OUT} 计入业务失败重试预算（{@code failureCount}）；</li>
 *   <li>{@link #LOST} 仅由服务端租约回收器或孤儿租约检测判定（如实表达外部副作用结果未知），计入失联转移预算（{@code failoverCount}）并触发 {@code ATTEMPT_LOST} 告警；</li>
 *   <li>{@link #WORKER_SHUTDOWN} 由应用滚动停机排空超时主动归还，既不扣业务重试预算也不扣失联转移次数。</li>
 * </ul>
 */
public enum AttemptStatus {

    /**
     * 已领取，尚无终态结果。
     */
    RUNNING,

    /**
     * 业务正常完成。
     */
    SUCCEEDED,

    /**
     * 业务执行失败，是否重试由策略决定。
     */
    FAILED,

    /**
     * 已超过执行时限。
     */
    TIMED_OUT,

    /**
     * 因主动取消运行而停止。
     */
    CANCELLED,

    /**
     * Worker 停机排空超时，主动归还租约。
     */
    WORKER_SHUTDOWN,

    /**
     * 租约失效且结果未知，仅由服务端判定。
     */
    LOST
}
