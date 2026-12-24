package com.wind.tianshu.core.enums;

/**
 * 停机错过触发时间窗后的补偿策略。
 */
public enum MisfirePolicy {

    /**
     * 补跑最近一次错过的计划时间点（仅补 1 次，跳过中间历史积压批次，默认）。
     */
    FIRE_ONCE,

    /**
     * 超过调度抖动容忍窗口后直接跳过错过批次，推进到当前时间之后的下一个计划点。
     */
    SKIP
}
