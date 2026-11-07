package com.wind.tianshu.support;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.WorkItemResolutionAction;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.WorkItemResolution;
import com.wind.tianshu.model.request.RerunJobRequest;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.Objects;

/**
 * 历史重跑的来源与选片规则；存储须在同一原子边界读取事实、复核授权并提交新运行。
 * 不把同轮自动恢复能力当作跨轮重复业务的许可。
 *
 * @author wuxp
 * @since 2026-11-06
 */
@NullMarked
public final class RerunTransitions {

    private RerunTransitions() {
    }

    /** 首次受理复核当前治理版本与来源快照；源处理器声明须仍可用，错误不修改任何事实。 */
    public static void validateSource(RerunJobRequest request, JobDefinition current, JobRun source,
                                      @Nullable HandlerCapability declared) {
        if (!source.jobKey().equals(request.jobKey())) {
            throw new SchedulerException(SchedulerError.NOT_FOUND, "来源运行不属于指定任务");
        }
        requireState(current.state() == JobDefinitionState.ENABLED, "当前定义不允许新运行");
        requireState(current.version() == request.expectedDefinitionVersion(), "当前定义版本已变化");
        requireState(source.state() != JobRunState.OPEN, "来源运行尚未结束");
        requireState(source.sharding() != null && source.handlerCapability() != null, "来源缺少正式分片或处理能力快照");
        requireState(source.handlerCapability().equals(declared), "来源处理能力声明已变化");
        requireState(source.handlerCapability().supports(source.executionPolicy().recoveryMode()), "来源策略超出处理能力");
        ExecutionInputLimits.validate(source.jobKey(), source.handlerKey(), source.parameters(), source.sharding(), source.handlerCapability());
    }

    /**
     * 复核所选工作版本、业务范围及核实前提；调用者另外复核当前有效授权。
     * recentResolutions 为此工作按结果版本倒序的最近两条记录，足以包含最后业务确认或唯一风险解除。
     */
    public static void validateWork(JobRun source, JobWorkItem work, long expectedVersion, List<WorkItemResolution> recentResolutions) {
        requireState(work.runId().equals(source.runId()), "工作不属于来源运行");
        requireState(work.version() == expectedVersion, "来源分片版本已变化");
        requireState(work.state().isTerminal(), "来源分片尚未结束");
        requireState(work.shard() != null, "来源工作缺少明确分片");
        var shard = work.shard();
        var sharding = source.sharding();
        requireState(sharding != null && shard.count() == sharding.count(), "来源分片总数与快照不一致");
        requireState(Objects.equals(shard.parameter(), sharding.parameters().get(shard.index())), "来源分片参数与快照不一致");
        requireState(work.parameters().equals(source.parameters()), "来源工作输入与运行快照不一致");
        requireState(!work.unresolvedExecution(), "来源分片仍有未核实执行风险");
        if (work.state() == JobWorkItemState.UNKNOWN) {
            boolean confirmed = recentResolutions.stream().anyMatch(resolution ->
                    resolution.request().action() == WorkItemResolutionAction.CONFIRM_SUCCEEDED
                            || resolution.request().action() == WorkItemResolutionAction.CONFIRM_FAILED);
            requireState(confirmed, "UNKNOWN 分片尚未完成业务结果核实");
        }
    }

    private static void requireState(boolean condition, String message) {
        if (!condition) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, message);
        }
    }
}
