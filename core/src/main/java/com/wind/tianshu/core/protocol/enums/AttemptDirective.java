package com.wind.tianshu.core.protocol.enums;

/**
 * 服务端在心跳响应中向在途分片尝试下发的执行控制指令（与上报侧 {@code AttemptStatus} 对称）。
 *
 * <p>控制信号仅作用于对应 {@code ShardAttemptId} 所标识的领取代次，不跨代次生效。
 */
public enum AttemptDirective {

    /**
     * 租约已正常续期，允许继续执行当前尝试。
     */
    CONTINUE,

    /**
     * 所属运行已受理取消请求，Worker 应触发协作停止并回报 {@code CANCELLED}。
     */
    CANCEL,

    /**
     * 当前尝试已超过作业配置的单次执行时限，Worker 应触发协作停止并回报 {@code TIMED_OUT}。
     */
    TIMEOUT,

    /**
     * 当前尝试租约已过期、已结算或已被改派，Worker 必须立即本地自围栏中止且不再上报结果。
     */
    FENCED
}
