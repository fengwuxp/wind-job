package com.wind.tianshu.spi.model;

import com.wind.tianshu.model.JobContext;
import org.jspecify.annotations.NullMarked;

import java.time.Instant;

/**
 * 一次领取返回的执行安排；执行者身份由领取请求绑定，重放不能延长授权。
 *
 * @param context 本次执行事实
 * @param handlerKey Worker 本地绑定的处理能力
 * @param parameters 工作级完整输入的编码文本
 * @param leaseExpiresAt 本次领取授权的到期时间
 * @param deadlineAt 本次尝试的固定截止时间
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record ExecutionAssignment(JobContext context, String handlerKey, String parameters, Instant leaseExpiresAt, Instant deadlineAt) {
}
