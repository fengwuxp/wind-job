package com.wind.tianshu.spi.model;

import com.wind.tianshu.spi.enums.ExecutionOutcome;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * 执行结果回报；响应丢失后重复回报，不得因此重新调用 Handler。
 *
 * @param attemptId 本次尝试身份，所属工作及代次由服务端定位
 * @param workerId 获授权的进程身份，仍需可信调用边界认证
 * @param outcome 业务执行者能够确认的结果
 * @param detail 脱敏结果说明；相同回报重试时不得改写内容
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record ReportExecutionRequest(String attemptId, String workerId, ExecutionOutcome outcome, @Nullable String detail) {
}
