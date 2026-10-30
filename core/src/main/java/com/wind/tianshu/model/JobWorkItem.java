package com.wind.tianshu.model;

import com.wind.tianshu.enums.JobWorkItemState;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;

/**
 * 可独立分配和恢复的工作事实；READY 不能推导为从未执行。
 *
 * @param workItemId 稳定工作标识，重试不改变
 * @param runId 所属运行
 * @param workKey 运行内稳定工作名称，不假定为分片编号
 * @param parameters 该工作单元的完整业务输入，Worker 解码为 Handler 参数
 * @param state 工作状态
 * @param currentAttemptId 当前有效授权对应的尝试；没有有效授权时为 null
 * @param unresolvedExecution 由尝试及处置记录投影的未核实执行事实，不是另一份独立真相
 * @param availableAt 最早可领取时间，重试等待也使用此字段
 * @param version 存储生成的工作版本，供并发处置与状态更新
 * @param shard 受理时冻结的分片事实；null 表示旧任意工作，不表示默认单片
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record JobWorkItem(String workItemId, String runId, String workKey, String parameters, JobWorkItemState state, @Nullable String currentAttemptId, boolean unresolvedExecution, Instant availableAt, long version, @Nullable Shard shard) {

    public JobWorkItem(String workItemId, String runId, String workKey, String parameters, JobWorkItemState state, @Nullable String currentAttemptId, boolean unresolvedExecution, Instant availableAt, long version) {
        this(workItemId, runId, workKey, parameters, state, currentAttemptId, unresolvedExecution, availableAt, version, null);
    }

    public JobWorkItem {
        boolean hasCurrentAttempt = currentAttemptId != null;
        if ((state == JobWorkItemState.CLAIMED) != hasCurrentAttempt) {
            throw new IllegalArgumentException("仅 CLAIMED 工作可以持有当前执行授权");
        }
        if (state == JobWorkItemState.CANCELLED && unresolvedExecution) {
            throw new IllegalArgumentException("历史执行未核实时不能确认取消");
        }
    }
}
