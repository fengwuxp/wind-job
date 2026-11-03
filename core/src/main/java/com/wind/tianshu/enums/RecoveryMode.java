package com.wind.tianshu.enums;

/**
 * 任务处理器声明可承受的同一 Run 自动恢复范围。
 * 本轮结束后正常周期可独立触发，不以该档位承诺业务数据永远只处理一次。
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
