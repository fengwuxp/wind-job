package com.wind.job.server.domain;

import com.wind.job.core.client.WindJobRunView;
import com.wind.job.core.definition.WindJobDefinition;
import com.wind.job.core.enums.JobRunStatus;
import com.wind.job.core.enums.ShardStatus;
import com.wind.job.core.enums.TriggerType;
import com.wind.job.core.protocol.ProtocolPreconditions;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

/**
 * 单次触发的冻结任务定义输入与运行聚合结果。重跑创建新运行并通过 {@code sourceRunId} 关联源运行，绝不重开已终结运行。
 *
 * @param namespace         所属命名空间（为空时自动归一化为 {@code default}）
 * @param appCode           所属应用编码
 * @param runId             运行全局唯一标识
 * @param definition        运行创建时冻结的任务定义（已合并手动触发动态参数）
 * @param triggerType       触发来源
 * @param triggerKey        命名空间、应用与任务内唯一的触发幂等键
 * @param scheduledAt       计划触发时刻（业务时间窗基准）
 * @param createdAt         运行创建时刻
 * @param status            运行聚合状态
 * @param cancelRequestedAt 首次受理取消请求的时刻，用于裁决超时与取消的先后顺序
 * @param completedAt       运行进入终态的完成时刻，运行中为空
 * @param sourceRunId       重跑关联的源运行标识，首次触发为空
 */
@NullMarked
public record JobRun(@Nullable String namespace, String appCode, String runId, WindJobDefinition definition,
                     TriggerType triggerType, String triggerKey, Instant scheduledAt, Instant createdAt,
                     JobRunStatus status, @Nullable Instant cancelRequestedAt, @Nullable Instant completedAt,
                     @Nullable String sourceRunId) {

    public JobRun {
        namespace = ProtocolPreconditions.normalizeNamespace(namespace);
        if ((status == JobRunStatus.RUNNING) != (completedAt == null)) {
            throw new IllegalArgumentException("终态与结束时间不一致");
        }
    }

    public JobRun(String appCode, String runId, WindJobDefinition definition, TriggerType triggerType,
                  String triggerKey, Instant scheduledAt, Instant createdAt, JobRunStatus status,
                  @Nullable Instant cancelRequestedAt, @Nullable Instant completedAt,
                  @Nullable String sourceRunId) {
        this(ProtocolPreconditions.DEFAULT_NAMESPACE, appCode, runId, definition, triggerType, triggerKey,
                scheduledAt, createdAt, status, cancelRequestedAt, completedAt, sourceRunId);
    }

    @Override
    public String namespace() {
        return namespace == null ? ProtocolPreconditions.DEFAULT_NAMESPACE : namespace;
    }

    /**
     * 创建新的运行中批次，冻结当时的定义快照与业务时间窗基准。
     *
     * @param namespace   所属命名空间
     * @param appCode     所属应用编码
     * @param definition  本次运行冻结的任务定义
     * @param type        触发来源
     * @param triggerKey  命名空间、应用与任务内的触发去重键
     * @param scheduledAt 计划触发时间
     * @param now         运行创建时刻
     * @param sourceRunId 重跑时的源运行标识，非重跑为 {@code null}
     * @return 新建的运行实体
     */
    public static JobRun start(String namespace, String appCode, WindJobDefinition definition, TriggerType type,
                               String triggerKey, Instant scheduledAt, Instant now, @Nullable String sourceRunId) {
        return new JobRun(namespace, appCode, UUID.randomUUID().toString(), definition, type, triggerKey,
                scheduledAt, now, JobRunStatus.RUNNING, null, null, sourceRunId);
    }

    public static JobRun start(String appCode, WindJobDefinition definition, TriggerType type, String triggerKey,
                               Instant scheduledAt, Instant now, @Nullable String sourceRunId) {
        return start(ProtocolPreconditions.DEFAULT_NAMESPACE, appCode, definition, type, triggerKey,
                scheduledAt, now, sourceRunId);
    }

    public JobKey key() {
        return new JobKey(namespace(), appCode, definition.jobCode());
    }

    public AppScope scope() {
        return new AppScope(namespace(), appCode);
    }

    /**
     * 首次受理协作取消请求，重复取消不覆盖首次取消时刻。
     *
     * @param now 受理时刻
     * @return 记录取消意图后的运行，已终结或已取消时返回当前实例
     */
    public JobRun cancel(Instant now) {
        if (status != JobRunStatus.RUNNING || cancelRequestedAt != null) {
            return this;
        }
        return new JobRun(namespace(), appCode, runId, definition, triggerType, triggerKey, scheduledAt, createdAt,
                status, now, null, sourceRunId);
    }

    /**
     * 当运行下所有分片均进入终态后执行唯一一次聚合收口（存在失败优先归为 FAILED，其次 CANCELLED，否则 SUCCEEDED）。
     *
     * @param states 本次运行下所有分片的当前状态集合
     * @param now    聚合完成时刻
     * @return 聚合后的运行实体，仍有未终结分片或已终结时返回当前实例
     * @throws IllegalArgumentException 分片状态集合为空
     */
    public JobRun aggregate(Set<ShardStatus> states, Instant now) {
        if (states.isEmpty()) {
            throw new IllegalArgumentException("运行必须包含分片");
        }
        if (status != JobRunStatus.RUNNING || states.contains(ShardStatus.RUNNING) || states.contains(ShardStatus.PENDING)) {
            return this;
        }
        JobRunStatus result = JobRunStatus.SUCCEEDED;
        if (states.contains(ShardStatus.FAILED)) {
            result = JobRunStatus.FAILED;
        } else if (states.contains(ShardStatus.CANCELLED)) {
            result = JobRunStatus.CANCELLED;
        }
        return new JobRun(namespace(), appCode, runId, definition, triggerType, triggerKey, scheduledAt, createdAt,
                result, cancelRequestedAt, now, sourceRunId);
    }

    /**
     * 投影为对外只读的运行状态视图。
     *
     * @return 运行管理状态视图
     */
    public WindJobRunView view() {
        return new WindJobRunView(namespace(), appCode, definition.jobCode(), definition.name(), runId, triggerType,
                status, scheduledAt, createdAt, completedAt, cancelRequestedAt != null, sourceRunId,
                definition.parameters());
    }
}
