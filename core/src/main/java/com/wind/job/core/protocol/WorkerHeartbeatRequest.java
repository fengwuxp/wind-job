package com.wind.job.core.protocol;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.List;

/**
 * 合并上报当前进程在绑定命名空间与应用下的全部在途分片尝试与增量日志批次。遗漏未确认的在途尝试超过宽限期将被服务端按孤儿收回。
 *
 * @param namespace 所属逻辑环境命名空间（缺省为 {@code default}）
 * @param appCode   所属应用编码
 * @param workerId  进程唯一标识
 * @param sequence  当前注册会话内的单调递增心跳序号，从 1 开始
 * @param running   当前仍在执行或待回报的分片尝试身份列表
 * @param logs      本周期产生新增日志的分片尝试日志批次
 */
@NullMarked
public record WorkerHeartbeatRequest(String namespace, String appCode, String workerId, long sequence,
                                     List<ShardAttemptId> running, List<AttemptLogBatch> logs) {

    public WorkerHeartbeatRequest(@Nullable String namespace, String appCode, String workerId, long sequence,
                                  List<ShardAttemptId> running, @Nullable List<AttemptLogBatch> logs) {
        String normalizedNs = ProtocolPreconditions.normalizeNamespace(namespace);
        ProtocolPreconditions.requireWorkerIdentity(appCode, workerId);
        if (sequence < 1) {
            throw new IllegalArgumentException("心跳序号必须为正数");
        }
        ProtocolPreconditions.requirePresent(running, "running");
        this.namespace = normalizedNs;
        this.appCode = appCode;
        this.workerId = workerId;
        this.sequence = sequence;
        this.running = List.copyOf(running);
        this.logs = logs == null ? List.of() : List.copyOf(logs);
    }

    public WorkerHeartbeatRequest(String appCode, String workerId, long sequence, List<ShardAttemptId> running,
                                  @Nullable List<AttemptLogBatch> logs) {
        this(ProtocolPreconditions.DEFAULT_NAMESPACE, appCode, workerId, sequence, running, logs);
    }
}
