package com.wind.tianshu.enums;

/**
 * 一次执行尝试的观测状态；结束后的尝试不得复活或改写。
 *
 * @author wuxp
 * @since 2026-10-13
 */
public enum ExecutionAttemptState {

    /**
     * 新协议已授权但尚未发放开始许可。
     */
    GRANTED,

    /**
     * 当前执行授权有效，不证明 Handler 已开始。
     */
    ACTIVE,

    /**
     * 准备阶段拒绝且未发放执行授权，或在开始许可前确认未执行并释放。
     */
    REJECTED,

    /**
     * 已接受成功回报。
     */
    SUCCEEDED,

    /**
     * 已接受失败回报。
     */
    FAILED,

    /**
     * 已确认协作退出，仍需保留停止原因。
     */
    CANCELLED,

    /** 已确认安全协作退出并重新等待分配；保留代次但不消耗失败重试预算。 */
    YIELDED,

    /**
     * 执行授权已失效，业务结果未确认。
     */
    EXPIRED,

    /**
     * 执行者明确回报无法确认业务结果。
     */
    UNCONFIRMED;

}
