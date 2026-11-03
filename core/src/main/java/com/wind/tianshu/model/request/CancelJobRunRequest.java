package com.wind.tianshu.model.request;

import org.jspecify.annotations.NullMarked;

/**
 * 带版本与请求身份的运行取消意图；接受请求不表示业务已经停止。
 *
 * @param runId 目标运行；调用边界核对其应用及任务归属
 * @param expectedVersion 首次接受时依据的运行版本，包含已取消或已终态的情形
 * @param requestId 本运行取消操作的稳定请求身份
 * @param operatorId 可信内网调用方声明的操作者，仅用于追溯，不构成认证
 * @param reason 操作原因，不应包含密钥或敏感业务参数
 * @author wuxp
 * @since 2026-11-02
 */
@NullMarked
public record CancelJobRunRequest(String runId, long expectedVersion, String requestId, String operatorId, String reason) {

    public CancelJobRunRequest {
        if (runId.isBlank() || expectedVersion < 1 || requestId.isBlank() || operatorId.isBlank() || reason.isBlank()) {
            throw new IllegalArgumentException("取消操作必须包含运行、版本、请求身份、操作者和原因");
        }
    }
}
