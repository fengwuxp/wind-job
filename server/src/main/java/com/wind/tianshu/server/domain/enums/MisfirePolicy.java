package com.wind.tianshu.server.domain.enums;

/**
 * 错过触发的处理策略。触发时刻与计划时刻的偏差超过 Server 的容忍阈值时视为错过。
 *
 * @author wuxp
 * @since 2026-12-23
 */
public enum MisfirePolicy {

    /**
     * 跳过错过的触发，等待下一个计划时刻。
     */
    SKIP,

    /**
     * 立即补跑一次；错过多次也只补一次。
     */
    FIRE_ONCE
}
