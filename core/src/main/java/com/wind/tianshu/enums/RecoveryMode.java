package com.wind.tianshu.enums;

/**
 * 任务处理器声明可承受的自动恢复范围。
 *
 * @author wuxp
 * @since 2026-10-29
 */
public enum RecoveryMode {

    /**
     * 不自动重复执行。
     */
    NONE,

    /**
     * 允许已确认失败后重试，不允许旧执行未知时重叠。
     */
    AFTER_FAILURE,

    /**
     * 允许旧执行结果未确认时恢复，业务必须能够承受重复及重叠。
     */
    INCLUDING_UNCONFIRMED
}
