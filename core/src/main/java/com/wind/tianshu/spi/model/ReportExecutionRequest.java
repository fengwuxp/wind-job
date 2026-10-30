package com.wind.tianshu.spi.model;

import com.wind.tianshu.spi.enums.ExecutionOutcome;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * 执行结果回报；响应丢失后重复回报，不得因此重新调用 Handler。
 *
 * @param attemptId 本次尝试身份，所属工作及代次由服务端定位
 * @param workerId 执行归属标识，身份信任由外围宿主约束；此字段不构成认证凭据
 * @param outcome 业务执行者能够确认的结果
 * @param detail 脱敏结果说明；相同回报重试时不得改写内容
 * @param retryable 已确认失败是否允许按任务策略重试；其他结果必须为 false
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record ReportExecutionRequest(String attemptId, String workerId, ExecutionOutcome outcome, @Nullable String detail, boolean retryable) {

    public ReportExecutionRequest {
        if (retryable && outcome != ExecutionOutcome.FAILED) {
            throw new IllegalArgumentException("只有失败结果可以标记为可重试");
        }
    }

    /**
     * 旧调用默认不可重试；需要自动重试时应明确声明。
     */
    public ReportExecutionRequest(String attemptId, String workerId, ExecutionOutcome outcome, @Nullable String detail) {
        this(attemptId, workerId, outcome, detail, false);
    }
}
