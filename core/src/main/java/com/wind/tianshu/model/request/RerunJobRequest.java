package com.wind.tianshu.model.request;

import com.wind.tianshu.model.JobKey;
import org.jspecify.annotations.NullMarked;

import java.util.Map;
import java.util.Objects;

/**
 * 基于既有运行快照重新受理明确分片；不携带新的业务参数或执行策略。
 *
 * @param jobKey 当前管理任务身份
 * @param sourceRunId 直接来源运行身份
 * @param expectedDefinitionVersion 当前定义版本条件，仅用于并发复核
 * @param sourceShardVersions 直接来源工作片号及其版本
 * @param requestId 重跑请求身份，在任务范围内用于幂等
 * @param operatorId 管理边界提供的操作者声明
 * @param reason 重跑原因
 * @author wuxp
 * @since 2026-11-06
 */
@NullMarked
public record RerunJobRequest(JobKey jobKey, String sourceRunId, long expectedDefinitionVersion,
                              Map<Integer, Long> sourceShardVersions, String requestId,
                              String operatorId, String reason) {

    public RerunJobRequest {
        Objects.requireNonNull(jobKey, "任务身份不能为空");
        if (sourceRunId.isBlank() || requestId.isBlank() || operatorId.isBlank() || reason.isBlank()) {
            throw new IllegalArgumentException("重跑必须包含来源、请求身份、操作者和原因");
        }
        if (expectedDefinitionVersion < 1) {
            throw new IllegalArgumentException("当前定义版本必须为正数");
        }
        if (sourceShardVersions.isEmpty()) {
            throw new IllegalArgumentException("至少选择一个来源分片");
        }
        sourceShardVersions.forEach((index, version) -> {
            if (index == null || index < 0 || version == null || version < 1) {
                throw new IllegalArgumentException("来源分片及版本必须为非负片号和正数版本");
            }
        });
        sourceShardVersions = Map.copyOf(sourceShardVersions);
    }
}
