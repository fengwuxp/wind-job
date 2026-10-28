package com.wind.tianshu.support.design.enums;

/**
 * 候选恢复许可；框架不能自行推断业务是否能够承受重复和重叠。
 *
 * @author wuxp
 * @since 2026-10-28
 */
public enum RecoveryMode {
    NONE,
    AFTER_FAILURE,
    INCLUDING_UNCONFIRMED
}
