package com.wind.tianshu.spi.model;

import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobContext;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Shard;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;

/**
 * 一次领取返回的执行安排；执行者身份由领取请求绑定，重放不能延长授权。
 *
 * @param context 本次执行事实
 * @param handlerKey Worker 本地绑定的处理能力
 * @param parameters 工作级完整输入的编码文本
 * @param leaseExpiresAt 本次领取授权的到期时间
 * @param deadlineAt 本次尝试的固定截止时间
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record ExecutionAssignment(WorkContext context, String handlerKey, String parameters, Instant leaseExpiresAt, Instant deadlineAt) {

    /** 从已核对的原工作生成持久授权，旧协议保留工作自己的完整输入。 */
    public static ExecutionAssignment granted(JobRun run, JobWorkItem work, ExecutionAttempt attempt) {
        return new ExecutionAssignment(contextOf(run, work, attempt), run.handlerKey(), work.parameters(),
                attempt.leaseExpiresAt(), attempt.deadlineAt());
    }

    static WorkContext contextOf(JobRun run, JobWorkItem work, ExecutionAttempt attempt) {
        return new WorkContext(run.jobKey(), run.runId(), work.workItemId(), work.workKey(),
                attempt.attemptId(), attempt.attemptNumber(), run.scheduledAt());
    }

    /** 只与首次授权的快照比对。后续续租不能改变同一领取请求的重放窗口。 */
    public void verifyOriginalLease(Instant originalLeaseExpiresAt) {
        if (!originalLeaseExpiresAt.equals(leaseExpiresAt)) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "领取回执与首次租约不一致");
        }
    }

    /** 按已核对的冻结分片还原响应。仅刷新存储时间样本，回执中的期限保持原值。 */
    public ShardExecutionAssignment forShard(Shard shard, Instant storeTime, @Nullable HandlerCapability capability) {
        JobContext job = new JobContext(context.jobKey(), context.runId(), context.workItemId(), shard.index(), shard.count(),
                shard.parameter(), context.attemptId(), context.attemptNumber(), context.scheduledAt());
        return new ShardExecutionAssignment(job, handlerKey, parameters, leaseExpiresAt, deadlineAt, storeTime, capability);
    }
}
