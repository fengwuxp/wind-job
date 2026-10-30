package com.wind.tianshu.spi.model;

import com.wind.tianshu.model.JobKey;
import org.jspecify.annotations.NullMarked;

import java.time.Instant;

/**
 * 旧工作协议中的执行事实；工作名称不代表固定分片，随旧 Store 协议迁移。
 *
 * @author wuxp
 * @since 2026-10-29
 */
@NullMarked
public record WorkContext(JobKey jobKey, String runId, String workItemId, String workKey, String attemptId, int attemptNumber, Instant scheduledAt) {
}
