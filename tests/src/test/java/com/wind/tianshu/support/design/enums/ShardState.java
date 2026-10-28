package com.wind.tianshu.support.design.enums;

/**
 * 分片调度生命周期；UNKNOWN 终结本轮，BLOCKED 保持人工核实的阻断。
 *
 * @author wuxp
 * @since 2026-10-28
 */
public enum ShardState {
    READY,
    CLAIMED,
    BLOCKED,
    SUCCEEDED,
    FAILED,
    CANCELLED,
    UNKNOWN;

    public boolean isTerminal() {
        return switch (this) {
            case SUCCEEDED, FAILED, CANCELLED, UNKNOWN -> true;
            default -> false;
        };
    }
}
