package com.wind.tianshu.client;

import com.wind.tianshu.WindJobContext;
import com.wind.tianshu.protocol.ShardAssignment;
import org.jspecify.annotations.NullMarked;

import java.time.Instant;

/**
 * Worker 内一次分片执行：处理器看到的上下文，以及取消标记。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
final class ShardExecution implements WindJobContext {

    private final ShardAssignment assignment;

    private volatile boolean cancelled;

    ShardExecution(ShardAssignment assignment) {
        this.assignment = assignment;
    }

    ShardAssignment assignment() {
        return assignment;
    }

    void cancel() {
        cancelled = true;
    }

    @Override
    public String jobName() {
        return assignment.jobName();
    }

    @Override
    public String runId() {
        return assignment.runId();
    }

    @Override
    public Instant scheduledTime() {
        return assignment.scheduledTime();
    }

    @Override
    public int shardIndex() {
        return assignment.shardIndex();
    }

    @Override
    public int shardTotal() {
        return assignment.shardTotal();
    }

    @Override
    public String shardParameter() {
        return assignment.shardParameter();
    }

    @Override
    public String jobParameter() {
        return assignment.jobParameter();
    }

    @Override
    public int attempt() {
        return assignment.attemptNo();
    }

    @Override
    public boolean isCancelled() {
        return cancelled;
    }
}
