package com.wind.tianshu.protocol;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.Objects;

/**
 * 回报一次分片执行的结果。同一执行重复回报是幂等的。
 *
 * @param workerId Worker 进程标识，必须是领取该执行的 Worker
 * @param shard    执行身份
 * @param outcome  执行结果
 * @param retryable 失败时是否允许重试；成功或取消时忽略
 * @param error    失败摘要，供运维查看，不应包含敏感数据
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record CompleteRequest(String workerId, ShardRef shard, ExecutionOutcome outcome, boolean retryable,
                              @Nullable String error) {

    public CompleteRequest {
        Objects.requireNonNull(workerId, "workerId");
        Objects.requireNonNull(shard, "shard");
        Objects.requireNonNull(outcome, "outcome");
    }
}
