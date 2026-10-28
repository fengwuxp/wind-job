package com.wind.tianshu.enums;

/**
 * 核心能力的可判别错误；描述文本不作为程序判断依据。
 *
 * @author wuxp
 * @since 2026-10-13
 */
public enum SchedulerError {

    /**
     * 指定对象不存在。
     */
    NOT_FOUND,

    /**
     * 版本或状态前提已经变化。
     */
    STATE_CONFLICT,

    /**
     * 同一请求身份对应不同内容。
     */
    REQUEST_CONFLICT,

    /**
     * 当前执行授权已经失效。
     */
    EXECUTION_EXPIRED,

    /**
     * 调用方无权操作该应用或对象。
     */
    ACCESS_DENIED,

    /**
     * 存储或通信暂不可用，不能当成空任务或不存在。
     */
    UNAVAILABLE;

}
