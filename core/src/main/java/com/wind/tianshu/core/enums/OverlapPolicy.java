package com.wind.tianshu.core.enums;

/**
 * 运行期重叠策略（前一次运行尚未结束时，新触发点到达的处理方式）。
 */
public enum OverlapPolicy {

    /**
     * 跳过本次触发（默认）。
     */
    SKIP,

    /**
     * 服务端持久化最多缓冲 1 次待执行触发，前次运行结束后立即补发一次（多次重叠合并为 1 次）。
     */
    BUFFER_ONE,

    /**
     * 允许并发运行新批次。
     */
    ALLOW
}
