package com.wind.tianshu.server.domain.enums;

import org.jspecify.annotations.NullMarked;

import java.util.Collection;

/**
 * 运行状态，由分片状态聚合得到。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public enum RunState {

    RUNNING,

    SUCCEEDED,

    FAILED,

    CANCELLED;

    /**
     * 聚合分片状态：存在未终结分片时为运行中；全部终结后，全部成功为成功，存在失败为失败，否则为取消。
     *
     * @param shardStates 运行内全部分片的状态，不能为空
     * @return 运行状态
     */
    public static RunState aggregate(Collection<ShardState> shardStates) {
        if (shardStates.isEmpty()) {
            throw new IllegalArgumentException("运行至少包含一个分片");
        }
        boolean anyOpen = shardStates.stream().anyMatch(state -> !state.isTerminal());
        if (anyOpen) {
            return RUNNING;
        }
        if (shardStates.stream().allMatch(state -> state == ShardState.SUCCEEDED)) {
            return SUCCEEDED;
        }
        if (shardStates.contains(ShardState.FAILED)) {
            return FAILED;
        }
        return CANCELLED;
    }

    /**
     * @return 是否为终态
     */
    public boolean isTerminal() {
        return this != RUNNING;
    }
}
