package com.wind.job.core.enums;

/**
 * 单次作业运行（{@code JobRun}）的生命周期聚合状态。
 *
 * <p>当运行下属的全部逻辑分片均进入终态后，服务端在末片收口事务中按确定性优先级（{@code FAILED > CANCELLED > SUCCEEDED}）一次性聚合终结运行；
 * 聚合为 {@link #FAILED} 时在事务提交后异步触发 {@code RUN_FAILED} 告警事件。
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
