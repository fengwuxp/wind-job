package com.wind.tianshu.server.domain;

import com.wind.tianshu.core.WindJobShard;
import com.wind.tianshu.core.definition.WindJobDispatch.PlannedSlice;
import com.wind.tianshu.core.definition.WindJobRetryPolicy;
import com.wind.tianshu.core.enums.AttemptStatus;
import com.wind.tianshu.core.enums.ShardStatus;
import com.wind.tianshu.core.protocol.ShardAttemptId;
import com.wind.tianshu.core.protocol.enums.AttemptDirective;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;

/**
 * 运行中的逻辑执行单元。代次只在领取时增加，业务失败和失联转移分别计数。
 *
 * @param runId 所属运行标识
 * @param shard 逻辑分片序号、总数与映射参数
 * @param targetWorkerId 广播创建时锁定的唯一目标，普通分片为空
 * @param status 分片当前状态
 * @param attemptEpoch 当前或最后一次领取代次，尚未领取为零
 * @param failureCount 已消耗的业务失败次数
 * @param failoverCount 已消耗的失联故障转移次数
 * @param availableAt 初次可领取时间或重试退避截止时间
 * @param leaseOwner 当前持有租约的节点，非运行中为空
 * @param claimedAt 当前代次的领取时刻，非运行中为空
 * @param leaseExpireAt 当前租约的到期时刻，非运行中为空
 * @param deadlineAt 执行截止时刻，无时限时为空
 * @param confirmed 是否收到当前代次的首次心跳
 */
@NullMarked
public record ShardTask(String runId, WindJobShard shard, @Nullable String targetWorkerId, ShardStatus status,
                        long attemptEpoch, int failureCount, int failoverCount, Instant availableAt,
                        @Nullable String leaseOwner, @Nullable Instant claimedAt, @Nullable Instant leaseExpireAt,
                        @Nullable Instant deadlineAt, boolean confirmed) {

    public ShardTask {
        if (attemptEpoch < 0 || failureCount < 0 || failoverCount < 0) {
            throw new IllegalArgumentException("执行代次及计数不能为负");
        }
        if (status == ShardStatus.RUNNING) {
            if (leaseOwner == null || claimedAt == null || leaseExpireAt == null || attemptEpoch == 0) {
                throw new IllegalArgumentException("执行中的分片必须持有完整租约");
            }
            if (targetWorkerId != null && !targetWorkerId.equals(leaseOwner)) {
                throw new IllegalArgumentException("广播分片不能转移目标");
            }
        } else if (leaseOwner != null || claimedAt != null || leaseExpireAt != null || deadlineAt != null || confirmed) {
            throw new IllegalArgumentException("非执行状态不能持有租约");
        }
    }

    /**
     * 从规划结果创建独立的重试预算，部分重跑保留原分片下标与总片数。
     *
     * @param runId 新运行标识
     * @param slice 规划切片
     * @param availableAt 允许首次领取的时刻
     * @return 未分配的分片
     */
    public static ShardTask pending(String runId, PlannedSlice slice, Instant availableAt) {
        return new ShardTask(runId, slice.shard(), slice.targetWorkerId(), ShardStatus.PENDING, 0, 0, 0,
                availableAt, null, null, null, null, false);
    }

    public ShardAttemptId attemptId() {
        return new ShardAttemptId(runId, shard.index(), attemptEpoch);
    }

    /**
     * 生成下一代租约，只有条件更新成功后才可发给节点。
     *
     * @param workerId 申请节点
     * @param now 授予时间
     * @param lease 租约时长
     * @param timeout 单次执行时限，空表示不限
     * @return 持有新租约的分片
     * @throws IllegalStateException 尚不可领取
     */
    public ShardTask claim(String workerId, Instant now, Duration lease, @Nullable Duration timeout) {
        if (status != ShardStatus.PENDING || availableAt.isAfter(now)) {
            throw new IllegalStateException("分片不可领取");
        }
        Instant deadline = timeout == null ? null : now.plus(timeout);
        return new ShardTask(runId, shard, targetWorkerId, ShardStatus.RUNNING, attemptEpoch + 1, failureCount,
                failoverCount, availableAt, workerId, now, now.plus(lease), deadline, false);
    }

    /**
     * 评估当前持有者的心跳控制指令：过期租约立即围栏拒绝，停止原因并存时保留先发生的一项。
     *
     * @param now         裁决时刻
     * @param cancelledAt 运行首次取消请求时间，未取消则为空
     * @return 当前持有者的心跳控制指令
     */
    public AttemptDirective evaluateDirective(Instant now, @Nullable Instant cancelledAt) {
        if (leaseExpireAt == null || !now.isBefore(leaseExpireAt)) {
            return AttemptDirective.FENCED;
        }
        return executionDirective(now, cancelledAt);
    }

    /**
     * 裁决仍匹配持有者和代次的尝试终态：真实回报仅按超时和取消的先后校正，不因刚过租约到期点而误拒。
     *
     * @param reported    当前代次的真实回报或回收器确认的失联状态
     * @param now         锁定分片后的裁决时刻
     * @param cancelledAt 运行首次取消请求时间
     * @return 校正后的最终尝试状态
     */
    public AttemptStatus resolveCompletionStatus(AttemptStatus reported, Instant now, @Nullable Instant cancelledAt) {
        if (reported == AttemptStatus.LOST) {
            return reported;
        }
        return switch (executionDirective(now, cancelledAt)) {
            case TIMEOUT -> AttemptStatus.TIMED_OUT;
            case CANCEL -> AttemptStatus.CANCELLED;
            case CONTINUE, FENCED -> reported;
        };
    }

    private AttemptDirective executionDirective(Instant now, @Nullable Instant cancelledAt) {
        if (deadlineAt != null && !now.isBefore(deadlineAt)
                && (cancelledAt == null || !cancelledAt.isBefore(deadlineAt))) {
            return AttemptDirective.TIMEOUT;
        }
        return cancelledAt == null ? AttemptDirective.CONTINUE : AttemptDirective.CANCEL;
    }

    /**
     * 判断当前租约是否从未收到心跳送达确认且领取时间已早于孤儿回收截止点。
     *
     * @param cutoff 允许按孤儿回收的最晚领取时刻
     * @return 未确认且已超过宽限期时返回 {@code true}
     */
    public boolean isUnconfirmedBefore(Instant cutoff) {
        return !confirmed && claimedAt != null && !claimedAt.isAfter(cutoff);
    }

    /**
     * 结算当前代次。业务异常与超时按退避重试，主动停机和失联不消耗业务重试预算。
     *
     * @param result 已按服务端时限和取消意图校正的结果
     * @param retryable 业务异常是否允许重试
     * @param cancelled 运行是否已请求取消
     * @param policy 运行创建时冻结的重试规则
     * @param maxFailovers 失联转移次数上限
     * @param now 结算时刻
     * @return 已释放租约的终态或待重试分片
     * @throws IllegalStateException 没有在途尝试或尝试仍在执行
     */
    public ShardTask settle(AttemptStatus result, boolean retryable, boolean cancelled,
                            WindJobRetryPolicy policy, int maxFailovers, Instant now) {
        if (status != ShardStatus.RUNNING || result == AttemptStatus.RUNNING) {
            throw new IllegalStateException("没有可结算的尝试");
        }
        if (result == AttemptStatus.CANCELLED || (cancelled && result != AttemptStatus.TIMED_OUT)) {
            return release(ShardStatus.CANCELLED, failureCount, failoverCount, now);
        }
        if (result == AttemptStatus.SUCCEEDED) {
            return release(ShardStatus.SUCCEEDED, failureCount, failoverCount, now);
        }
        if (result == AttemptStatus.WORKER_SHUTDOWN) {
            boolean transfer = policy.failover() && targetWorkerId == null;
            return release(transfer ? ShardStatus.PENDING : ShardStatus.FAILED, failureCount, failoverCount, now);
        }
        if (result == AttemptStatus.LOST) {
            if (policy.canFailover(failoverCount + 1, maxFailovers, targetWorkerId == null)) {
                return release(ShardStatus.PENDING, failureCount, failoverCount + 1, now);
            }
            return release(ShardStatus.FAILED, failureCount, failoverCount, now);
        }
        int failures = failureCount + 1;
        if (!cancelled && policy.canRetryOnFailure(failures, retryable || result == AttemptStatus.TIMED_OUT)) {
            return release(ShardStatus.PENDING, failures, failoverCount, now.plus(policy.backoff()));
        }
        return release(ShardStatus.FAILED, failures, failoverCount, now);
    }

    private ShardTask release(ShardStatus next, int failures, int transfers, Instant now) {
        Instant available = next == ShardStatus.PENDING ? now : availableAt;
        return new ShardTask(runId, shard, targetWorkerId, next, attemptEpoch, failures, transfers, available,
                null, null, null, null, false);
    }
}
