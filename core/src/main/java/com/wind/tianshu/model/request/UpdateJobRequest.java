package com.wind.tianshu.model.request;

import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobSpec;
import org.jspecify.annotations.NullMarked;

/**
 * 配置条件更新；调用方须处于宿主允许的管理范围，操作人声明本身不构成认证。
 *
 * @param jobKey 不可更改的任务身份
 * @param expectedVersion 修改所依据的定义版本
 * @param requestId 本任务配置更新作用域的稳定请求身份
 * @param spec 完整新配置，不能隐式合并旧参数
 * @param operatorId 管理边界提供的操作者声明；缺省内网 HTTP 不验证其真实身份
 * @param reason 修改原因，不应包含密钥或敏感业务参数
 * @author wuxp
 * @since 2026-10-30
 */
@NullMarked
public record UpdateJobRequest(JobKey jobKey, long expectedVersion, String requestId, JobSpec spec, String operatorId, String reason) {
    public UpdateJobRequest {
        if (expectedVersion < 1 || requestId.isBlank() || operatorId.isBlank() || reason.isBlank()) {
            throw new IllegalArgumentException("配置更新必须包含版本、请求身份、操作者和原因");
        }
    }
}
