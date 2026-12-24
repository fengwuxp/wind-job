package com.wind.tianshu.core.client;

import com.wind.tianshu.core.enums.JobRunStatus;
import com.wind.tianshu.core.enums.TriggerType;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.Map;

/**
 * 单次作业运行的管理状态视图，反映创建运行时的冻结输入及查询时刻的聚合进展。
 *
 * @param appCode         所属应用编码
 * @param jobCode         所属作业编码
 * @param runId           运行全局唯一标识
 * @param triggerType     本次运行的触发来源
 * @param status          运行聚合状态
 * @param scheduledAt     计划触发时刻（业务时间窗基准，可能早于实际创建时刻）
 * @param createdAt       运行创建时刻
 * @param completedAt     全部分片进入终态的完成时刻，运行中为空
 * @param cancelRequested 是否已受理取消请求，最终状态仍以 {@code status} 为准
 * @param sourceRunId     重跑对应的源运行标识，非重跑触发为空
 * @param parameters      当前运行最终生效的只读参数快照
 */
@NullMarked
public record WindJobRunView(String appCode, String jobCode, String runId, TriggerType triggerType,
                             JobRunStatus status, Instant scheduledAt, Instant createdAt, @Nullable Instant completedAt,
                             boolean cancelRequested, @Nullable String sourceRunId, Map<String, Object> parameters) {

    public WindJobRunView {
        parameters = Map.copyOf(parameters);
    }
}
