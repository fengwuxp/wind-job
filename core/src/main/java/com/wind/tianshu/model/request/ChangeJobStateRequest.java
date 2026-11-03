package com.wind.tianshu.model.request;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.model.JobKey;
import org.jspecify.annotations.NullMarked;

/**
 * 带请求身份的定义状态变更；暂停、恢复与退役共享同一任务内的请求空间。
 *
 * @param jobKey 目标任务
 * @param expectedVersion 首次接受时依据的定义版本；重放原请求不再校验当前版本
 * @param requestId 任务状态操作的稳定请求身份
 * @param nextState 目标状态；相同状态仅记录接受事实，不增加定义版本或重置计划
 * @param operatorId 可信内网调用方声明的操作者，仅用于追溯，不构成认证
 * @param reason 操作原因，不应包含密钥或敏感业务参数
 * @author wuxp
 * @since 2026-11-02
 */
@NullMarked
public record ChangeJobStateRequest(JobKey jobKey, long expectedVersion, String requestId,
                                    JobDefinitionState nextState, String operatorId, String reason) {

    public ChangeJobStateRequest {
        if (expectedVersion < 1 || requestId.isBlank() || operatorId.isBlank() || reason.isBlank()) {
            throw new IllegalArgumentException("状态操作必须包含版本、请求身份、操作者和原因");
        }
    }
}
