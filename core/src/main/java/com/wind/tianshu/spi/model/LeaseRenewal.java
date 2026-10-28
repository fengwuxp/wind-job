package com.wind.tianshu.spi.model;

import org.jspecify.annotations.NullMarked;

import java.time.Instant;

/**
 * 有效授权的续租确认；执行权失效通过明确错误返回。
 *
 * @param leaseExpiresAt 续租后存储确认的到期时间
 * @param stopRequested 是否请求在途执行协作停止，不表示停止已经完成
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record LeaseRenewal(Instant leaseExpiresAt, boolean stopRequested) {
}
