package com.wind.tianshu.server.domain.enums;

/**
 * 计划触发时上一次运行尚未结束的处理策略。手动触发与重跑不受此策略限制。
 *
 * @author wuxp
 * @since 2026-12-23
 */
public enum OverlapPolicy {

    /**
     * 跳过本次触发，对应 ElasticJob 的 monitorExecution。
     */
    SKIP,

    /**
     * 允许多个运行并行。
     */
    ALLOW
}
