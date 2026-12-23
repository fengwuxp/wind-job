package com.wind.tianshu.server.domain.enums;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RunStateTests {

    /**
     * 存在未终结分片时运行仍在进行；全部终结后按成功、失败、取消的优先级聚合。
     */
    @Test
    void testAggregate() {
        assertEquals(RunState.RUNNING, RunState.aggregate(List.of(ShardState.SUCCEEDED, ShardState.PENDING)));
        assertEquals(RunState.SUCCEEDED, RunState.aggregate(List.of(ShardState.SUCCEEDED, ShardState.SUCCEEDED)));
        assertEquals(RunState.FAILED,
                RunState.aggregate(List.of(ShardState.SUCCEEDED, ShardState.FAILED, ShardState.CANCELLED)));
        assertEquals(RunState.CANCELLED, RunState.aggregate(List.of(ShardState.SUCCEEDED, ShardState.CANCELLED)));
    }
}
