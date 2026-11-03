package com.wind.tianshu.enums;

/**
 * 错过计划时点时的处理，不改变业务失败恢复策略。
 *
 * @author wuxp
 * @since 2026-10-30
 */
public enum MisfirePolicy {
    /** 消费错过时点，不产生补偿运行。 */
    SKIP,
    /** 合并为最后一个错过的计划时点，只补一次。 */
    FIRE_ONCE
}
