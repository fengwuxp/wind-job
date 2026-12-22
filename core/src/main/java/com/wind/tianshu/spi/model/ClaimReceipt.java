package com.wind.tianshu.spi.model;

import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.support.ExecutionTransitions;
import org.jspecify.annotations.NullMarked;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * 非空领取批次的持久回执。保留两种协议已有的 JSON 结构，存储负责在同一事务内复核整批。
 * 只按本次存储时间检查原授权，不能重算期限、替换输入或给部分有效的批次补发新授权。
 *
 * @param request 首次领取的完整请求
 * @param assignments 原授权及其工作范围，顺序与首次响应一致
 * @param shards 是否为固定分片协议，旧任意工作为 false
 * @author wuxp
 * @since 2026-12-22
 */
@NullMarked
public record ClaimReceipt(ClaimWorkRequest request, List<ExecutionAssignment> assignments, boolean shards) {

    public ClaimReceipt {
        assignments = List.copyOf(assignments);
    }

    /** 使用回执确定锁范围之前，先核对请求、协议和批次内的工作身份。 */
    public void validateRequest(ClaimWorkRequest incoming, boolean sharded) {
        if (!incoming.equals(request)) {
            throw new SchedulerException(SchedulerError.REQUEST_CONFLICT, "相同领取身份对应不同请求");
        }
        if (sharded != shards) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "领取身份已用于其他工作类型");
        }
        if (assignments.isEmpty() || assignments.size() > request.capacity()) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "领取回执的批次数量不合法");
        }
        Set<String> workIds = new HashSet<>();
        for (ExecutionAssignment assignment : assignments) {
            WorkContext context = assignment.context();
            if (context == null || context.jobKey() == null || !request.application().equals(context.jobKey().application())
                    || context.jobKey().name() == null || context.workItemId() == null || context.attemptId() == null) {
                throw new SchedulerException(SchedulerError.STATE_CONFLICT, "领取回执缺少有效的执行归属");
            }
            if (!workIds.add(context.workItemId())) {
                throw new SchedulerException(SchedulerError.STATE_CONFLICT, "领取回执重复包含同一工作");
            }
        }
    }

    /** 逐项核对锁后重读的运行、工作和尝试。续租允许延长当前授权，但不延长原回执窗口。 */
    public void validateReplay(ExecutionAssignment recorded, JobRun run, JobWorkItem work, ExecutionAttempt attempt, Instant now) {
        attempt.requireValidGrant(request.workerId(), work, now);
        ExecutionTransitions.validateWorkScope(run, work);
        if (shards != (work.shard() != null) || !request.handlerKeys().contains(run.handlerKey())
                || !recorded.context().equals(ExecutionAssignment.contextOf(run, work, attempt))
                || !run.handlerKey().equals(recorded.handlerKey()) || !work.parameters().equals(recorded.parameters())) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "领取回执与原授权或冻结输入不一致");
        }
        if (!attempt.deadlineAt().equals(recorded.deadlineAt()) || recorded.leaseExpiresAt().isAfter(attempt.leaseExpiresAt())) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "领取回执与原授权期限不一致");
        }
        if (!recorded.leaseExpiresAt().isAfter(now)) {
            throw new SchedulerException(SchedulerError.EXECUTION_EXPIRED, "原领取批次的授权已失效");
        }
    }
}
