package com.wind.tianshu.server.service;

import org.jspecify.annotations.NullMarked;

import java.time.Duration;
import java.util.Objects;

/**
 * 调度运行参数。
 *
 * @param lease             分片租约时长；Worker 失联后最迟在此时长后被判定为结果未知
 * @param heartbeatInterval Worker 心跳间隔；也是收回未送达领取的宽限期
 * @param misfireThreshold  触发偏差的容忍阈值，超过视为错过触发
 * @param maxPollWait       长轮询的最长挂起时长
 * @param pollCheckInterval 长轮询挂起期间重新检查的间隔
 * @param workerExpiry      多久没有心跳的 Worker 记录会被清除
 * @param batchSize         触发与回收循环每轮处理的最大条数
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record SchedulerSettings(Duration lease, Duration heartbeatInterval, Duration misfireThreshold,
                                Duration maxPollWait, Duration pollCheckInterval, Duration workerExpiry,
                                int batchSize) {

    public SchedulerSettings {
        Objects.requireNonNull(lease, "lease");
        Objects.requireNonNull(heartbeatInterval, "heartbeatInterval");
        Objects.requireNonNull(misfireThreshold, "misfireThreshold");
        Objects.requireNonNull(maxPollWait, "maxPollWait");
        Objects.requireNonNull(pollCheckInterval, "pollCheckInterval");
        Objects.requireNonNull(workerExpiry, "workerExpiry");
        if (heartbeatInterval.multipliedBy(2).compareTo(lease) > 0) {
            throw new IllegalArgumentException("租约时长至少应为心跳间隔的 2 倍");
        }
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize 必须大于 0");
        }
    }

    /**
     * @return 默认参数：租约 30s、心跳 10s、错过阈值 30s、长轮询 30s、检查间隔 1s、Worker 过期 5min、批量 100
     */
    public static SchedulerSettings defaults() {
        return new SchedulerSettings(Duration.ofSeconds(30), Duration.ofSeconds(10), Duration.ofSeconds(30),
                Duration.ofSeconds(30), Duration.ofSeconds(1), Duration.ofMinutes(5), 100);
    }

    /**
     * @return 视为活跃 Worker 的心跳窗口，用于领取均衡
     */
    public Duration activeWorkerWindow() {
        return heartbeatInterval.multipliedBy(3);
    }
}
