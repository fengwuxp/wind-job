package com.wind.job.core.protocol;

import com.wind.job.core.enums.AttemptStatus;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.List;

/**
 * 提交单次分片尝试的终态执行结果与尾批日志；同一代次重复提交不会覆盖已结算的终态。
 *
 * @param namespace    所属逻辑环境命名空间（缺省为 {@code default}）
 * @param appCode      所属应用编码
 * @param workerId     进程唯一标识
 * @param attemptId    本次尝试的唯一身份与代次围栏标识
 * @param status       业务执行终态或停机主动归还状态（禁止客户端自行宣告 {@code LOST}）
 * @param retryable    业务失败或超时后是否允许按任务重试策略退避重跑
 * @param errorMessage 可空的失败原因摘要
 * @param logs         尚未随心跳上传的尾批日志行
 */
@NullMarked
public record WorkerCompleteRequest(String namespace, String appCode, String workerId, ShardAttemptId attemptId,
                                    AttemptStatus status, boolean retryable, @Nullable String errorMessage,
                                    List<String> logs) {

    public WorkerCompleteRequest(@Nullable String namespace, String appCode, String workerId, ShardAttemptId attemptId,
                                 AttemptStatus status, boolean retryable, @Nullable String errorMessage,
                                 @Nullable List<String> logs) {
        String normalizedNs = ProtocolPreconditions.normalizeNamespace(namespace);
        ProtocolPreconditions.requireWorkerIdentity(appCode, workerId);
        ProtocolPreconditions.requirePresent(attemptId, "attemptId");
        ProtocolPreconditions.requirePresent(status, "status");
        if (status == AttemptStatus.RUNNING || status == AttemptStatus.LOST) {
            throw new IllegalArgumentException("不允许回报该尝试状态");
        }
        this.namespace = normalizedNs;
        this.appCode = appCode;
        this.workerId = workerId;
        this.attemptId = attemptId;
        this.status = status;
        this.retryable = retryable;
        this.errorMessage = errorMessage;
        this.logs = logs == null ? List.of() : List.copyOf(logs);
    }

    public WorkerCompleteRequest(String appCode, String workerId, ShardAttemptId attemptId, AttemptStatus status,
                                 boolean retryable, @Nullable String errorMessage, @Nullable List<String> logs) {
        this(ProtocolPreconditions.DEFAULT_NAMESPACE, appCode, workerId, attemptId, status, retryable, errorMessage, logs);
    }
}
