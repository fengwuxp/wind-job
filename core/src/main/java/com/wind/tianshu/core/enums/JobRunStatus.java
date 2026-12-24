package com.wind.tianshu.core.enums;

/**
 * 运行的聚合状态。全部分片结束后只能收口一次。
 */
public enum JobRunStatus {

    /**
     * 仍有待领取或正在执行的分片。
     */
    RUNNING,

    /**
     * 所有分片成功。
     */
    SUCCEEDED,

    /**
     * 至少一个分片最终失败。
     */
    FAILED,

    /**
     * 存在取消分片，且没有失败分片。
     */
    CANCELLED
}
