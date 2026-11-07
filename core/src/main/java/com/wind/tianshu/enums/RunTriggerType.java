package com.wind.tianshu.enums;

/**
 * 本轮受理来源；延迟不自动解释为进程停机，阻挡也不等同于业务失败。
 *
 * @author wuxp
 * @since 2026-10-30
 */
public enum RunTriggerType {
    MANUAL,

    /** 基于已结束运行快照的人工重跑。 */
    RERUN,
    SCHEDULED,
    MISFIRE_DELAY,
    MISFIRE_BLOCKED
}
