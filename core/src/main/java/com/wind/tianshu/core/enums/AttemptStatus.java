package com.wind.tianshu.core.enums;

/**
 * 一次租约的执行事实。每个代次从 RUNNING 收口到唯一终态。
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
