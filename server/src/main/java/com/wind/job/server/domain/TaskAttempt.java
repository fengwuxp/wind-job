package com.wind.job.server.domain;

import com.wind.job.core.enums.AttemptStatus;
import com.wind.job.core.protocol.ShardAttemptId;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.UUID;

/**
 * 单次租约代次的执行尝试历史。领取时追加创建，终态仅收口一次，增量日志通过同一代次关联查询。
 *
 * @param runId        所属运行唯一标识
 * @param shardIndex   零基分片序号
 * @param attemptEpoch 从 1 递增的租约领取代次
 * @param workerId     获得该代次租约的节点标识
 * @param status       尝试当前或最终状态
 * @param startedAt    服务端授予租约的起始时刻
 * @param completedAt  服务端完成终态结算的时刻，运行中为空
 * @param errorMessage 失败或失联原因摘要，成功或运行中为空
 * @param traceId      当前尝试与 Worker 侧日志采集共用的追踪标识
 */
@NullMarked
public record TaskAttempt(String runId, int shardIndex, long attemptEpoch, String workerId, AttemptStatus status,
                          Instant startedAt, @Nullable Instant completedAt, @Nullable String errorMessage,
                          String traceId) {

    public TaskAttempt {
        if ((status == AttemptStatus.RUNNING) != (completedAt == null)) {
            throw new IllegalArgumentException("尝试状态和完成时间不一致");
        }
    }

    /**
     * 为成功授予的租约代次创建运行中尝试记录并分配独立 32 位小写十六进制追踪号（兼容 WindTraceContext 与 W3C OpenTelemetry）。
     *
     * @param attemptId 本次分片尝试唯一身份
     * @param workerId  获得租约的节点标识
     * @param now       授予时刻
     * @return 运行中的尝试记录
     */
    public static TaskAttempt start(ShardAttemptId attemptId, String workerId, Instant now) {
        String traceId = UUID.randomUUID().toString().replace("-", "");
        return new TaskAttempt(attemptId.runId(), attemptId.shardIndex(), attemptId.attemptEpoch(), workerId,
                AttemptStatus.RUNNING, now, null, null, traceId);
    }
}
