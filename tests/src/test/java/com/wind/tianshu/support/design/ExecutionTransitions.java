package com.wind.tianshu.support.design;

import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.support.design.JobExecutionDesign.ExecutionAttempt;
import com.wind.tianshu.support.design.JobExecutionDesign.JobRun;
import com.wind.tianshu.support.design.JobExecutionDesign.JobShard;
import com.wind.tianshu.support.design.JobExecutionDesign.RecoveryPolicy;
import com.wind.tianshu.support.design.enums.AttemptState;
import com.wind.tianshu.support.design.enums.RecoveryMode;
import com.wind.tianshu.support.design.enums.ShardState;
import org.jspecify.annotations.NullMarked;

import java.time.Instant;

/**
 * 候选核心迁移规则：只消费当前事实及显式时间，不依赖 H2、线程、网络或系统时钟。
 * 存储提供者在同一事务内读取事实、调用规则并应用结果；业务和 Worker 不选择后继状态。
 *
 * @author wuxp
 * @since 2026-10-28
 */
@NullMarked
final class ExecutionTransitions {

    private ExecutionTransitions() {
    }

    static Transition afterReport(JobRun run, JobShard shard, ExecutionAttempt attempt, ExecutionOutcome outcome,
                                  boolean retryable, boolean unresolvedHistory, Instant now) {
        return switch (outcome) {
            case SUCCEEDED -> finish(AttemptState.SUCCEEDED, ShardState.SUCCEEDED, shard);
            case FAILED -> {
                if (retryable) {
                    yield recover(run, shard, AttemptState.FAILED, unresolvedHistory, now);
                }
                ShardState state = ShardState.FAILED;
                if (unresolvedHistory) {
                    state = uncertainState(run.snapshot().recoveryPolicy());
                }
                yield finish(AttemptState.FAILED, state, shard);
            }
            case UNCONFIRMED -> recover(run, shard, AttemptState.UNCONFIRMED, true, now);
            case STOPPED -> afterStop(run, shard, attempt, unresolvedHistory, now);
        };
    }

    static Transition afterExpiry(JobRun run, JobShard shard, Instant now) {
        return recover(run, shard, AttemptState.EXPIRED, true, now);
    }

    static ShardState afterCancellation(JobRun run, boolean unresolvedHistory) {
        if (unresolvedHistory) {
            return uncertainState(run.snapshot().recoveryPolicy());
        }
        return ShardState.CANCELLED;
    }

    private static Transition afterStop(JobRun run, JobShard shard, ExecutionAttempt attempt, boolean unresolvedHistory, Instant now) {
        if (run.cancelRequested()) {
            return finish(AttemptState.CANCELLED, afterCancellation(run, unresolvedHistory), shard);
        }
        if (!attempt.yieldRequested()) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "没有协作停止意图");
        }
        RecoveryPolicy policy = run.snapshot().recoveryPolicy();
        if (unresolvedHistory && policy.mode() != RecoveryMode.INCLUDING_UNCONFIRMED) {
            return finish(AttemptState.YIELDED, ShardState.BLOCKED, shard);
        }
        return new Transition(AttemptState.YIELDED, ShardState.READY, shard.retries(), now);
    }

    private static Transition recover(JobRun run, JobShard shard, AttemptState attemptState, boolean unresolved, Instant now) {
        RecoveryPolicy policy = run.snapshot().recoveryPolicy();
        boolean permitted = policy.mode() != RecoveryMode.NONE;
        if (unresolved) {
            permitted = policy.mode() == RecoveryMode.INCLUDING_UNCONFIRMED;
        }
        boolean hasBudget = shard.retries() < policy.maxRetries();
        if (permitted && hasBudget && !run.cancelRequested()) {
            return new Transition(attemptState, ShardState.READY, shard.retries() + 1, now.plus(policy.retryDelay()));
        }
        if (unresolved) {
            return finish(attemptState, uncertainState(policy), shard);
        }
        return finish(attemptState, ShardState.FAILED, shard);
    }

    private static ShardState uncertainState(RecoveryPolicy policy) {
        if (policy.mode() == RecoveryMode.INCLUDING_UNCONFIRMED) {
            return ShardState.UNKNOWN;
        }
        return ShardState.BLOCKED;
    }

    private static Transition finish(AttemptState attemptState, ShardState shardState, JobShard shard) {
        return new Transition(attemptState, shardState, shard.retries(), shard.availableAt());
    }

    /**
     * 同一次原子提交需要共同写入的后继，属于实现协作值而非业务输入。
     */
    record Transition(AttemptState attemptState, ShardState shardState, int retries, Instant availableAt) {
    }
}
