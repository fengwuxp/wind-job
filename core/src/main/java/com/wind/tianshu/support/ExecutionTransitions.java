package com.wind.tianshu.support;

import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.WorkItemResolutionAction;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.WorkItemResolution;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.jspecify.annotations.NullMarked;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * 根据冻结执行策略和持久事实计算工作状态；调用方须在原子提交边界内应用结果。
 *
 * @author wuxp
 * @since 2026-10-29
 */
@NullMarked
public final class ExecutionTransitions {

    private ExecutionTransitions() {
    }

    public static JobWorkItemState afterReport(JobRun run, JobWorkItem work, ReportExecutionRequest report, int attempts, Instant now) {
        boolean stopped = stopped(run, now);
        boolean unresolved = work.unresolvedExecution() || report.outcome() == ExecutionOutcome.UNCONFIRMED;
        boolean permitted = unresolved ? run.executionPolicy().allowsUnconfirmedRecovery() : run.executionPolicy().allowsFailureRetry();
        boolean mayRetry = !stopped && permitted && attempts < run.executionPolicy().maxAttempts();
        JobWorkItemState unresolvedEnd = endUnconfirmed(run);
        return switch (report.outcome()) {
            case SUCCEEDED -> JobWorkItemState.SUCCEEDED;
            case FAILED -> {
                if (report.retryable() && mayRetry) {
                    yield JobWorkItemState.READY;
                }
                if (unresolved) {
                    yield unresolvedEnd;
                }
                yield JobWorkItemState.FAILED;
            }
            case UNCONFIRMED -> {
                if (mayRetry) {
                    yield JobWorkItemState.READY;
                }
                yield unresolvedEnd;
            }
            case STOPPED -> {
                if (report.yieldRequested()) {
                    if (run.handlerCapability() == null || !run.handlerCapability().safeYield()) {
                        throw new SchedulerException(SchedulerError.STATE_CONFLICT, "运行未声明安全让出能力");
                    }
                    if (!stopped) {
                        // 当前已退出的尝试不消耗失败预算，但不能解除更早的未知风险。
                        if (unresolved && !run.executionPolicy().allowsUnconfirmedRecovery()) {
                            yield unresolvedEnd;
                        }
                        if (attempts <= run.executionPolicy().maxAttempts()) {
                            yield JobWorkItemState.READY;
                        }
                        yield unresolved ? unresolvedEnd : JobWorkItemState.FAILED;
                    }
                }
                if (!stopped) {
                    throw new SchedulerException(SchedulerError.STATE_CONFLICT, "没有停止请求或截止事实");
                }
                if (unresolved) {
                    yield endUnconfirmed(run);
                }
                yield run.cancelRequestedAt() != null ? JobWorkItemState.CANCELLED : JobWorkItemState.FAILED;
            }
        };
    }

    /**
     * 对已失效且未确认的授权决定是否可以依据旧策略恢复。
     */
    public static JobWorkItemState afterExpiry(JobRun run, int attempts, Instant now) {
        if (!stopped(run, now) && run.executionPolicy().allowsUnconfirmedRecovery() && attempts < run.executionPolicy().maxAttempts()) {
            return JobWorkItemState.READY;
        }
        return endUnconfirmed(run);
    }

    /**
     * 对运行已经停止的待领取工作决定后继。
     */
    public static JobWorkItemState afterStop(JobRun run, JobWorkItem work, Instant now) {
        if (!stopped(run, now)) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "运行尚未停止");
        }
        if (work.unresolvedExecution()) {
            return endUnconfirmed(run);
        }
        return run.cancelRequestedAt() != null ? JobWorkItemState.CANCELLED : JobWorkItemState.FAILED;
    }

    /**
     * 对已确认未开始的执行决定后继，不改变已有未知事实。
     */
    public static JobWorkItemState afterNotStarted(JobRun run, JobWorkItem work, Instant now) {
        if (stopped(run, now)) {
            return afterStop(run, work, now);
        }
        if (work.unresolvedExecution() && !run.executionPolicy().allowsUnconfirmedRecovery()) {
            return endUnconfirmed(run);
        }
        return JobWorkItemState.READY;
    }

    /**
     * 计算人工业务确认后的调度状态；后验核实不等同旧执行风险解除，也不重开已结束的工作。
     * 旧 BLOCKED 继续转换业务状态；正式 UNKNOWN 仅记录确认，保持历史调度终态。
     *
     * @param run 工作所属的运行快照
     * @param work 原子边界内读取的工作事实
     * @param request 成功或失败确认；身份、版本及非空依据由存储边界复核
     * @param recentResolutions 同一工作按结果版本倒序的最近两条处置；旧 BLOCKED 可传空列表
     * @return 工作后继状态，不包含版本增加或处置记录写入
     * @throws SchedulerException 状态不允许确认，或更改结论却沿用最近确认的依据引用
     */
    public static JobWorkItemState afterBusinessConfirmation(JobRun run, JobWorkItem work, ResolveWorkItemRequest request,
                                                             List<WorkItemResolution> recentResolutions) {
        WorkItemResolutionAction action = request.action();
        boolean confirmingSuccess = action == WorkItemResolutionAction.CONFIRM_SUCCEEDED;
        if (!confirmingSuccess && action != WorkItemResolutionAction.CONFIRM_FAILED) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "仅支持成功或失败业务确认");
        }
        if (work.state() == JobWorkItemState.BLOCKED) {
            return confirmingSuccess ? JobWorkItemState.SUCCEEDED : JobWorkItemState.FAILED;
        }
        boolean formalUnknown = run.sharding() != null && work.shard() != null && work.state() == JobWorkItemState.UNKNOWN;
        if (!formalUnknown) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "仅允许待核实工作或正式未知分片确认业务结果");
        }
        // UNKNOWN 不再转为其它调度状态；风险解除至多接受一次，其余仅有业务确认。
        // 因此若已有后验业务确认，它必定位于最近两条处置中；重放不追加记录。
        for (WorkItemResolution previous : recentResolutions) {
            WorkItemResolutionAction previousAction = previous.request().action();
            boolean businessConfirmation = previousAction == WorkItemResolutionAction.CONFIRM_SUCCEEDED
                    || previousAction == WorkItemResolutionAction.CONFIRM_FAILED;
            if (!businessConfirmation || previous.result().state() != JobWorkItemState.UNKNOWN) {
                continue;
            }
            if (previousAction != action && previous.request().evidence().equals(request.evidence())) {
                throw new SchedulerException(SchedulerError.STATE_CONFLICT, "更改业务核实结论须提供新的依据引用");
            }
            break;
        }
        return JobWorkItemState.UNKNOWN;
    }

    /** 正式分片不再继续本轮时保留未知终态；旧任意工作保留原有人工阻断语义。 */
    private static JobWorkItemState endUnconfirmed(JobRun run) {
        if (run.sharding() != null) {
            return JobWorkItemState.UNKNOWN;
        }
        return JobWorkItemState.BLOCKED;
    }

    private static boolean stopped(JobRun run, Instant now) {
        Duration runTimeout = run.executionPolicy().runTimeout();
        return run.state() != JobRunState.OPEN || run.cancelRequestedAt() != null
                || (runTimeout != null && !run.acceptedAt().plus(runTimeout).isAfter(now));
    }
}
