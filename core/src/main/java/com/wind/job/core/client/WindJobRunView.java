package com.wind.job.core.client;

import com.wind.job.core.enums.JobRunStatus;
import com.wind.job.core.enums.TriggerType;
import com.wind.job.core.protocol.ProtocolPreconditions;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.Map;

/**
 * 单次任务运行（{@code JobRun}）的生命周期聚合状态视图。
 *
 * <p>运行创建时冻结任务定义、展示名称与合并业务参数快照，后续修改任务定义不影响已创建的运行；
 * {@code cancelRequested} 仅表示服务端已受理取消请求，在途分片需经心跳协作停止收口后，{@code status} 才会进入最终终态。
 *
 * @param namespace       所属逻辑环境命名空间
 * @param appCode         所属应用编码
 * @param jobCode         所属任务编码
 * @param jobName         运行创建时冻结的任务展示名称
 * @param runId           运行全局唯一标识
 * @param triggerType     本次运行的直接触发来源（计划、手动或重跑）
 * @param status          运行当前聚合状态（全部分片收口后按“失败优先于取消、取消优先于成功”唯一确定）
 * @param scheduledAt     计划触发时刻（推荐业务时间窗基准，重试与重跑保持不变，可能早于 {@code createdAt}）
 * @param createdAt       运行记录实际创建时刻
 * @param completedAt     全部分片进入终态的运行收口时刻，运行中为 {@code null}
 * @param cancelRequested 是否已受理人工取消请求，最终结果仍以 {@code status} 为准
 * @param sourceRunId     重跑对应的源运行标识，非重跑触发为 {@code null}（源运行后续被历史清理后该引用仍保留）
 * @param parameters      运行创建时冻结的合并业务参数只读快照
 */
@NullMarked
public record WindJobRunView(String namespace, String appCode, String jobCode, String jobName, String runId,
                             TriggerType triggerType, JobRunStatus status, Instant scheduledAt, Instant createdAt,
                             @Nullable Instant completedAt, boolean cancelRequested, @Nullable String sourceRunId,
                             Map<String, Object> parameters) {

    public WindJobRunView {
        namespace = ProtocolPreconditions.normalizeNamespace(namespace);
        jobName = (jobName == null || jobName.isBlank()) ? jobCode : jobName;
        parameters = Map.copyOf(parameters);
    }
}
