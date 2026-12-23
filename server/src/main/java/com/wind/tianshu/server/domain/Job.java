package com.wind.tianshu.server.domain;

import com.wind.tianshu.server.domain.enums.MisfirePolicy;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * 任务定义。
 * <p>
 * {@code nextFireTime} 是下一个计划时刻：停用或未配置 Cron 时为空。多个 Server 并发触发时，
 * 以 {@code version} 为条件推进它，只有推进成功的一方创建运行。
 *
 * @param key          任务身份
 * @param config       任务配置
 * @param enabled      是否启用计划触发；停用不影响手动触发与在途运行
 * @param nextFireTime 下一个计划时刻
 * @param version      乐观锁版本，由存储在每次更新时递增
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record Job(JobKey key, JobConfig config, boolean enabled, @Nullable Instant nextFireTime, long version) {

    public Job {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(config, "config");
    }

    /**
     * 新建任务，版本从 0 开始。
     *
     * @param key     任务身份
     * @param config  任务配置
     * @param enabled 是否启用
     * @param now     当前时刻
     * @return 新任务
     */
    public static Job create(JobKey key, JobConfig config, boolean enabled, Instant now) {
        return new Job(key, config, enabled, enabled ? config.nextFireTime(now) : null, 0L);
    }

    /**
     * 替换配置。启用状态下从当前时刻重新计算下一个计划时刻。
     *
     * @param newConfig 新配置
     * @param now       当前时刻
     * @return 更新后的任务
     */
    public Job reconfigure(JobConfig newConfig, Instant now) {
        return new Job(key, newConfig, enabled, enabled ? newConfig.nextFireTime(now) : null, version);
    }

    /**
     * 启用计划触发，从当前时刻开始计算；停用期间错过的触发不补跑。
     *
     * @param now 当前时刻
     * @return 更新后的任务
     */
    public Job enable(Instant now) {
        return new Job(key, config, true, config.nextFireTime(now), version);
    }

    /**
     * @return 停用后的任务
     */
    public Job disable() {
        return new Job(key, config, false, null, version);
    }

    /**
     * @param now 当前时刻
     * @return 是否到了计划触发时刻
     */
    public boolean isDue(Instant now) {
        return enabled && nextFireTime != null && !nextFireTime.isAfter(now);
    }

    /**
     * 计算本次到期的触发：偏差不超过容忍阈值时正常触发；超过时按错过策略补跑一次或跳过。
     * 无论是否触发，下一个计划时刻都从当前时刻重新计算，错过的多次触发至多补一次。
     *
     * @param now               当前时刻
     * @param misfireThreshold  触发偏差的容忍阈值
     * @return 触发计划
     * @throws IllegalStateException 任务尚未到期
     */
    public FirePlan planFire(Instant now, Duration misfireThreshold) {
        if (!isDue(now)) {
            throw new IllegalStateException("任务尚未到期：" + key);
        }
        Instant scheduled = Objects.requireNonNull(nextFireTime);
        boolean onTime = !scheduled.plus(misfireThreshold).isBefore(now);
        boolean fire = onTime || config.misfire() == MisfirePolicy.FIRE_ONCE;
        Job advanced = new Job(key, config, enabled, config.nextFireTime(now), version);
        return new FirePlan(fire ? scheduled : null, advanced);
    }

    /**
     * 一次到期处理的结果。
     *
     * @param scheduledTime 本次触发的计划时刻；为空表示跳过
     * @param advanced      推进了下一个计划时刻的任务
     */
    public record FirePlan(@Nullable Instant scheduledTime, Job advanced) {
    }
}
