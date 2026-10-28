package com.wind.tianshu.model;

import org.jspecify.annotations.NullMarked;

import java.time.Instant;

/**
 * 提供给业务处理器的只读执行信息；不包含存储、通信或租约控制句柄。
 *
 * @param jobKey 任务身份
 * @param runId 本轮运行标识
 * @param workItemId 稳定工作标识，可辅助限定运行内的业务去重
 * @param workKey 本轮工作名称
 * @param attemptId 本次尝试标识，不能单独用作重试间的业务幂等键
 * @param attemptNumber 本次执行代次
 * @param scheduledAt 冻结的原计划时间，业务日期由业务输入明确表达
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record JobContext(JobKey jobKey, String runId, String workItemId, String workKey, String attemptId, int attemptNumber, Instant scheduledAt) {
}
