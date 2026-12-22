package com.wind.tianshu.support;

import com.wind.tianshu.enums.ExecutionAttemptState;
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
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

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

    /** 核对所属运行和冻结的分片范围。旧任意工作的输入可逐项不同，不能从工作键推断片号。 */
    public static void validateWorkScope(JobRun run, JobWorkItem work) {
        var sharding = run.sharding();
        var shard = work.shard();
        if (!run.runId().equals(work.runId()) || (sharding == null) != (shard == null)) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "工作与运行归属或分片类型不一致");
        }
        if (sharding == null || shard == null) {
            return;
        }
        if (shard.count() != sharding.count() || !Objects.equals(shard.parameter(), sharding.parameters().get(shard.index()))
                || !run.parameters().equals(work.parameters())) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "分片范围或输入与运行快照不一致");
        }
    }

    /**
     * 仅供存储适配器实现三个带版本的旧写入口。版本和后继是一组条件，不能用缺失的后继表示无条件写入。
     * 已受理回报先重放，首次写入才核对这组条件。旧签名退役时一并移除，不参与持久化。
     *
     * @param runVersion 旧调用依据的运行版本
     * @param workVersion 旧调用依据的工作版本
     * @param nextState 原始后继断言。缺失时仍可重放已接受的回报，首次提交不能匹配任何实际后继
     * @author wuxp
     * @since 2026-12-21
     */
    public record ExpectedTransition(long runVersion, long workVersion, @Nullable JobWorkItemState nextState) {

        /** 在写事务内比较当前版本。版本不符时旧入口返回 false，不推进状态。 */
        public boolean matchesVersions(JobRun run, JobWorkItem work) {
            return run.version() == runVersion && work.version() == workVersion;
        }
    }

    /** 根据回报和已裁决的工作后继记录尝试终态。只有安全退出并回到 READY 才记为让出。 */
    public static ExecutionAttemptState reportedAttemptState(ExecutionOutcome outcome, JobWorkItemState nextState) {
        return switch (outcome) {
            case SUCCEEDED -> ExecutionAttemptState.SUCCEEDED;
            case FAILED -> ExecutionAttemptState.FAILED;
            case STOPPED -> nextState == JobWorkItemState.READY ? ExecutionAttemptState.YIELDED : ExecutionAttemptState.CANCELLED;
            case UNCONFIRMED -> ExecutionAttemptState.UNCONFIRMED;
        };
    }

    /** 尝试结束后用本次存储时间重新排队。未开始和安全让出不等待失败重试延迟，终态保留原时间。 */
    public static Instant nextAvailability(JobRun run, JobWorkItem work, JobWorkItemState nextState,
                                           ExecutionAttemptState outcome, Instant recordedAt) {
        if (nextState != JobWorkItemState.READY) {
            return work.availableAt();
        }
        if (outcome == ExecutionAttemptState.REJECTED || outcome == ExecutionAttemptState.YIELDED) {
            return recordedAt;
        }
        return recordedAt.plus(run.executionPolicy().retryDelay());
    }

    /** 依据冻结策略、当前风险和已占用的尝试预算决定回报后继。安全让出必须符合处理器承诺。 */
    public static JobWorkItemState afterReport(JobRun run, JobWorkItem work, ReportExecutionRequest report, int attempts, Instant now) {
        boolean stopped = isStopped(run, now);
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
        if (!isStopped(run, now) && run.executionPolicy().allowsUnconfirmedRecovery() && attempts < run.executionPolicy().maxAttempts()) {
            return JobWorkItemState.READY;
        }
        return endUnconfirmed(run);
    }

    /**
     * 对运行已经停止的待领取工作决定后继。
     */
    public static JobWorkItemState afterStop(JobRun run, JobWorkItem work, Instant now) {
        if (!isStopped(run, now)) {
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
        if (isStopped(run, now)) {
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

    /** 根据存储时间判断本轮是否已终结、请求取消或达到整轮期限。此判断不能证明业务线程已退出。 */
    public static boolean isStopped(JobRun run, Instant now) {
        if (run.state() != JobRunState.OPEN || run.cancelRequestedAt() != null) {
            return true;
        }
        Duration runTimeout = run.executionPolicy().runTimeout();
        return runTimeout != null && !run.acceptedAt().plus(runTimeout).isAfter(now);
    }
}
