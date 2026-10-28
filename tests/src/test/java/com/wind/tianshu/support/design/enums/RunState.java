package com.wind.tianshu.support.design.enums;

import java.util.List;

/**
 * 对完整分片集合的汇总；不因为某片已经失败而提前结束仍有在途分片的运行。
 *
 * @author wuxp
 * @since 2026-10-28
 */
public enum RunState {
    OPEN,
    SUCCEEDED,
    FAILED,
    CANCELLED,
    UNKNOWN;

    public static RunState aggregate(List<ShardState> states) {
        boolean unknown = false;
        boolean failed = false;
        boolean cancelled = false;
        for (ShardState state : states) {
            if (!state.isTerminal()) {
                return OPEN;
            }
            unknown |= state == ShardState.UNKNOWN;
            failed |= state == ShardState.FAILED;
            cancelled |= state == ShardState.CANCELLED;
        }
        if (unknown) {
            return UNKNOWN;
        }
        if (failed) {
            return FAILED;
        }
        if (cancelled) {
            return CANCELLED;
        }
        return SUCCEEDED;
    }
}
