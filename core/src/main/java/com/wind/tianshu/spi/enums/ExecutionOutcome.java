package com.wind.tianshu.spi.enums;

/**
 * 执行者回报的事实；重试和终态判断由调度端负责。
 *
 * @author wuxp
 * @since 2026-10-13
 */
public enum ExecutionOutcome {

    /**
     * 本次工作已同步完成。
     */
    SUCCEEDED,

    /**
     * 本次处理失败，不能据此推导业务没有副作用。
     */
    FAILED,

    /**
     * 执行者已经协作退出，不能仅因发送中断就回报此值。
     */
    STOPPED,

    /**
     * 业务结果无法确认，需要保留未知事实。
     */
    UNCONFIRMED;

}
