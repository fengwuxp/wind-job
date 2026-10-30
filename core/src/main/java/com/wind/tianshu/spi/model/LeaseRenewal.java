package com.wind.tianshu.spi.model;

import org.jspecify.annotations.NullMarked;

import java.time.Instant;
import java.util.Objects;

/**
 * 有效授权的续租确认；执行权失效通过明确错误返回。
 *
 * @param leaseExpiresAt 续租后存储确认的到期时间
 * @param stopRequested 是否请求在途执行协作停止，不表示停止已经完成
 * @param storeTime 此次续租的存储侧授权校验时间
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record LeaseRenewal(Instant leaseExpiresAt, boolean stopRequested, Instant storeTime) {

    public LeaseRenewal {
        Objects.requireNonNull(storeTime, "存储时间样本不能为空");
        if (!leaseExpiresAt.isAfter(storeTime)) {
            throw new IllegalArgumentException("存储时间样本时授权必须有效");
        }
    }
}
