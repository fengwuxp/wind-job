package com.wind.tianshu.core.protocol;

import com.wind.tianshu.core.WindJobShard;
import org.jspecify.annotations.NullMarked;

import java.time.Instant;
import java.util.Map;

/**
 * 服务端通过长轮询派发给 Worker 执行的单次分片任务载荷。
 *
 * <p>同时封装本次尝试的围栏身份（{@link #attemptId()}，仅供 Worker 运行时续租与回报，不向业务代码暴露）
 * 以及运行创建时刻冻结的只读业务输入（作业编码、目标处理器、计划时刻、逻辑分片与合并参数）。
 *
 * @param attemptId   本次领取授予的分片尝试唯一身份
 * @param jobCode     所属作业编码
 * @param handlerName 目标业务处理器名称
 * @param scheduledAt 本次运行的计划触发时刻（重试与重跑保持不变）
 * @param shard       分配给本次执行的逻辑分片切片
 * @param parameters  运行创建时冻结的合并业务参数快照
 * @param traceId     本次尝试与日志采集共用的链路追踪标识
 */
@NullMarked
public record ShardExecutionTask(ShardAttemptId attemptId, String jobCode, String handlerName, Instant scheduledAt,
                                 WindJobShard shard, Map<String, Object> parameters, String traceId) {

    public ShardExecutionTask {
        ProtocolPreconditions.requirePresent(attemptId, "attemptId");
        ProtocolPreconditions.requirePresent(shard, "shard");
        if (shard.index() != attemptId.shardIndex()) {
            throw new IllegalArgumentException("分片尝试标识与逻辑分片序号不一致");
        }
        parameters = Map.copyOf(parameters);
    }
}
