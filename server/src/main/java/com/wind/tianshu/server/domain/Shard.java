package com.wind.tianshu.server.domain;

import com.wind.tianshu.server.domain.enums.AttemptOutcome;
import com.wind.tianshu.server.domain.enums.ShardState;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * 运行内的一个逻辑分片。
 * <p>
 * {@code attemptNo} 每次领取加 1，作为 fencing 令牌：续租和回报都以它为条件，过期执行的回报被拒绝。
 * {@code failureCount} 只统计真正执行过且失败（含结果未知）的次数，用于判断重试预算；
 * 未开始就被收回的领取不计入。
 *
 * @param runId        运行标识
 * @param shardIndex   分片序号
 * @param jobKey       所属任务，冗余保存以便按应用领取
 * @param handler      处理器名称，冗余保存以便按处理器领取
 * @param parameter    分片参数
 * @param state        分片状态
 * @param attemptNo    最近一次领取的执行序号，尚未领取时为 0
 * @param failureCount 已消耗的失败次数
 * @param workerId     持有租约的 Worker，仅 RUNNING 时有值
 * @param claimedAt    最近一次领取时刻，仅 RUNNING 时有值
 * @param leaseUntil   租约到期时刻，仅 RUNNING 时有值
 * @param deadline     本次执行的超时时刻，仅 RUNNING 且配置了超时时有值
 * @param availableAt  最早可领取时刻
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record Shard(String runId, int shardIndex, JobKey jobKey, String handler, String parameter, ShardState state,
                    int attemptNo, int failureCount, @Nullable String workerId, @Nullable Instant claimedAt,
                    @Nullable Instant leaseUntil, @Nullable Instant deadline, Instant availableAt) {

    public Shard {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(jobKey, "jobKey");
        Objects.requireNonNull(handler, "handler");
        Objects.requireNonNull(parameter, "parameter");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(availableAt, "availableAt");
        boolean holdsLease = workerId != null && claimedAt != null && leaseUntil != null;
        if ((state == ShardState.RUNNING) != holdsLease || (state != ShardState.RUNNING && deadline != null)) {
            throw new IllegalArgumentException("只有运行中的分片持有租约：" + runId + "#" + shardIndex);
        }
    }

    /**
     * 创建立即可领取的分片。
     *
     * @param run        所属运行
     * @param shardIndex 分片序号
     * @param now        当前时刻
     * @return 待领取分片
     */
    static Shard pending(Run run, int shardIndex, Instant now) {
        if (shardIndex < 0 || shardIndex >= run.config().shardingTotal()) {
            throw new IllegalArgumentException("分片序号超出范围：" + shardIndex);
        }
        return new Shard(run.runId(), shardIndex, run.jobKey(), run.config().handler(),
                run.config().shardParameter(shardIndex), ShardState.PENDING, 0, 0, null, null, null, null, now);
    }

    /**
     * @param now 当前时刻
     * @return 是否可被领取
     */
    public boolean isClaimable(Instant now) {
        return state == ShardState.PENDING && !availableAt.isAfter(now);
    }

    /**
     * 由 Worker 领取，执行序号加 1 并授予租约。
     *
     * @param worker  领取者
     * @param now     当前时刻
     * @param lease   租约时长
     * @param timeout 执行超时，{@link Duration#ZERO} 表示不限
     * @return 运行中的分片
     * @throws IllegalStateException 分片不可领取
     */
    public Shard claim(String worker, Instant now, Duration lease, Duration timeout) {
        if (!isClaimable(now)) {
            throw new IllegalStateException("分片不可领取：" + runId + "#" + shardIndex);
        }
        Instant newDeadline = timeout.isZero() ? null : now.plus(timeout);
        return new Shard(runId, shardIndex, jobKey, handler, parameter, ShardState.RUNNING, attemptNo + 1, failureCount,
                worker, now, now.plus(lease), newDeadline, availableAt);
    }

    /**
     * @param worker  Worker 标识
     * @param attempt 执行序号
     * @return 该执行是否仍持有本分片
     */
    public boolean isHeldBy(String worker, int attempt) {
        return state == ShardState.RUNNING && attemptNo == attempt && worker.equals(workerId);
    }

    /**
     * 续租。
     *
     * @param newLeaseUntil 新的租约到期时刻
     * @return 续租后的分片
     */
    public Shard renew(Instant newLeaseUntil) {
        requireRunning();
        return new Shard(runId, shardIndex, jobKey, handler, parameter, state, attemptNo, failureCount, workerId,
                claimedAt, newLeaseUntil, deadline, availableAt);
    }

    /**
     * @param now 当前时刻
     * @return 租约是否已到期
     */
    public boolean isLeaseExpired(Instant now) {
        return state == ShardState.RUNNING && Objects.requireNonNull(leaseUntil).isBefore(now);
    }

    /**
     * @param now 当前时刻
     * @return 本次执行是否已超时
     */
    public boolean isPastDeadline(Instant now) {
        return state == ShardState.RUNNING && deadline != null && deadline.isBefore(now);
    }

    /**
     * 结束本次执行并决定下一个状态。
     * <p>
     * 成功与取消直接进入终态；运行已请求取消时，失败或结果未知也记为取消。
     * 可重试的失败，或开启失效转移时的结果未知，在重试预算内回到待领取并等待退避时长，否则记为失败。
     *
     * @param outcome         本次执行结果
     * @param retryable       失败是否允许重试，仅对 {@link AttemptOutcome#FAILED} 有意义
     * @param cancelRequested 运行是否已请求取消
     * @param config          运行的配置快照
     * @param now             当前时刻
     * @return 更新后的分片
     */
    public Shard settle(AttemptOutcome outcome, boolean retryable, boolean cancelRequested, JobConfig config,
                        Instant now) {
        requireRunning();
        if (outcome == AttemptOutcome.SUCCEEDED) {
            return finish(ShardState.SUCCEEDED, failureCount);
        }
        if (outcome == AttemptOutcome.CANCELLED || cancelRequested) {
            return finish(ShardState.CANCELLED, failureCount);
        }
        int failures = failureCount + 1;
        boolean retryAllowed = outcome == AttemptOutcome.FAILED ? retryable : config.failover();
        if (retryAllowed && failures < config.maxAttempts()) {
            return new Shard(runId, shardIndex, jobKey, handler, parameter, ShardState.PENDING, attemptNo, failures,
                    null, null, null, null, now.plus(config.retryBackoff()));
        }
        return finish(ShardState.FAILED, failures);
    }

    /**
     * 收回 Worker 未收到的领取：回到立即可领取，不消耗重试预算。
     *
     * @param now 当前时刻
     * @return 待领取分片
     */
    public Shard unclaim(Instant now) {
        requireRunning();
        return new Shard(runId, shardIndex, jobKey, handler, parameter, ShardState.PENDING, attemptNo, failureCount,
                null, null, null, null, now);
    }

    /**
     * 取消尚未领取的分片。
     *
     * @return 已取消的分片
     */
    public Shard cancelPending() {
        if (state != ShardState.PENDING) {
            throw new IllegalStateException("只能直接取消待领取的分片：" + runId + "#" + shardIndex);
        }
        return finish(ShardState.CANCELLED, failureCount);
    }

    private Shard finish(ShardState terminal, int failures) {
        return new Shard(runId, shardIndex, jobKey, handler, parameter, terminal, attemptNo, failures, null, null, null,
                null, availableAt);
    }

    private void requireRunning() {
        if (state != ShardState.RUNNING) {
            throw new IllegalStateException("分片不在运行中：" + runId + "#" + shardIndex);
        }
    }
}
