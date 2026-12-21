package com.wind.tianshu.spi.model;

import com.wind.tianshu.model.JobKey;
import org.jspecify.annotations.NullMarked;

import java.time.Instant;

/**
 * 一次尝试的固定归属。不携带业务输入、结果或当前授权状态。
 *
 * @param jobKey 所属应用和任务
 * @param runId 所属运行
 * @param workItemId 所属工作
 * @param attemptId 尝试标识
 * @param workerId 原执行实例
 * @param claimedAt 存储确认的领取时间，用作日志保留期起点
 * @author wuxp
 * @since 2026-12-21
 */
@NullMarked
public record AttemptOwner(JobKey jobKey, String runId, String workItemId, String attemptId, String workerId, Instant claimedAt) {
}
