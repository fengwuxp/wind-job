package com.wind.tianshu.server.domain.enums;

/**
 * 运行的触发来源。
 *
 * @author wuxp
 * @since 2026-12-23
 */
public enum TriggerType {

    /**
     * 按 Cron 计划触发。
     */
    SCHEDULED,

    /**
     * 管理端手动触发。
     */
    MANUAL,

    /**
     * 基于历史运行的配置快照重跑。
     */
    RERUN
}
