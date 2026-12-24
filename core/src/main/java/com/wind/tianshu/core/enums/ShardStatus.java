package com.wind.tianshu.core.enums;

/**
 * 逻辑分片的状态。重试和故障转移均复用原分片。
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
