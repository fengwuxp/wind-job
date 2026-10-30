package com.wind.tianshu.support.design.enums;

/**
 * 一次授权的结果；正常让出、已失效授权与无法确认的业务结果分别留痕。
 *
 * @author wuxp
 * @since 2026-10-28
 */
public enum AttemptState {
    ACTIVE,

    /**
     * 绑定不兼容且执行入口尚未占用，分片可重新分配。
     */
    REJECTED,
    SUCCEEDED,
    FAILED,
    CANCELLED,
    YIELDED,
    EXPIRED,
    UNCONFIRMED
}
