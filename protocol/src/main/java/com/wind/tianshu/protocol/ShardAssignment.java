package com.wind.tianshu.protocol;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.Objects;

/**
 * 领取到的一个分片执行。{@code (runId, shardIndex, attemptNo)} 是本次执行的身份，
 * 心跳与回报都必须原样带回；{@code attemptNo} 落后于 Server 记录时视为过期执行。
 *
 * @param runId          运行标识
 * @param shardIndex     分片序号
 * @param attemptNo      执行序号，作为 fencing 令牌
 * @param jobName        任务名称
 * @param handler        处理器名称
 * @param shardTotal     分片总数
 * @param shardParameter 分片参数，未配置时为空串
 * @param jobParameter   任务参数，未配置时为空串
 * @param scheduledTime  计划触发时刻
 * @param deadline       执行超时时刻；为空表示不限
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record ShardAssignment(String runId, int shardIndex, int attemptNo, String jobName, String handler, int shardTotal,
                              String shardParameter, String jobParameter, Instant scheduledTime,
                              @Nullable Instant deadline) {

    public ShardAssignment {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(jobName, "jobName");
        Objects.requireNonNull(handler, "handler");
        Objects.requireNonNull(shardParameter, "shardParameter");
        Objects.requireNonNull(jobParameter, "jobParameter");
        Objects.requireNonNull(scheduledTime, "scheduledTime");
    }

    /**
     * @return 本次执行的身份引用
     */
    public ShardRef ref() {
        return new ShardRef(runId, shardIndex, attemptNo);
    }
}
