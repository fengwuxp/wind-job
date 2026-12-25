package com.wind.job.core.enums;

/**
 * 单次作业运行（{@code JobRun}）的直接触发来源，与作业定义中的计划触发器类型（如 Cron、固定频率）解耦。
 *
 * <p>仅 {@link #SCHEDULED} 受作业重叠策略（{@link OverlapPolicy}）约束；{@link #MANUAL} 与 {@link #RERUN} 按应用、作业、操作类别及 {@code requestId} 独立幂等防重。
 */
public enum TriggerType {

    /**
     * 按计划到期触发，含补偿和缓冲。
     */
    SCHEDULED,

    /**
     * 客户端或控制台主动触发，可指定延迟。
     */
    MANUAL,

    /**
     * 沿用历史运行输入创建新运行。
     */
    RERUN
}
