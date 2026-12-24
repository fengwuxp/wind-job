package com.wind.tianshu.core.enums;

/**
 * 运行的直接来源，独立于定义中的计划表达式类型。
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
