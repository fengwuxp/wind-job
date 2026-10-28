package com.wind.tianshu.enums;

/**
 * 任务定义对后续运行受理的控制状态；不改变已受理运行。
 *
 * @author wuxp
 * @since 2026-10-13
 */
public enum JobDefinitionState {

    /**
     * 允许受理新运行。
     */
    ENABLED,

    /**
     * 暂停新运行，既有运行继续收尾。
     */
    PAUSED,

    /**
     * 定义已退役，仅保留查询和既有运行的处理。
     */
    RETIRED;

}
