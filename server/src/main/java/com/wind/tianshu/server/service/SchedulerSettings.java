package com.wind.tianshu.server.service;

import org.jspecify.annotations.NullMarked;

import java.time.Duration;

/**
 * 调度运行参数。
 *
 * @param leaseDuration     分片租约有效期，到期后由下一轮回收判定为结果未知
 * @param heartbeatInterval Worker 心跳间隔，租约时长至少覆盖三个心跳周期
 * @param misfireThreshold  触发偏差的容忍阈值，超过视为错过触发
 * @param maxPollWait       长轮询的最长挂起时长
 * @param pollCheckInterval 有挂起轮询时跨副本探测就绪分片的间隔
 * @param workerExpiry      多久没有心跳的 Worker 记录会被清除
 * @param batchSize         触发与回收循环每轮处理的最大条数
 * @param maxFailovers      每片允许的失联转移次数，不影响主动归还
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record SchedulerSettings(Duration leaseDuration, Duration heartbeatInterval, Duration misfireThreshold,
                                Duration maxPollWait, Duration pollCheckInterval, Duration workerExpiry,
                                int batchSize, int maxFailovers) {

    public SchedulerSettings {
        if (heartbeatInterval.multipliedBy(3).compareTo(leaseDuration) > 0) {
            throw new IllegalArgumentException("租约时长至少应为心跳间隔的 3 倍");
        }
        if (heartbeatInterval.toMillis() < 1 || pollCheckInterval.toMillis() < 1 || workerExpiry.toMillis() < 1
                || misfireThreshold.isNegative() || maxPollWait.isNegative() || maxFailovers < 0) {
            throw new IllegalArgumentException("运行间隔须为正，容忍窗口、等待时长和转移上限不能为负");
        }
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize 必须大于 0");
        }
    }

    /**
     * 使用 30 秒租约和 10 秒心跳，每秒检查一次调度库。
     *
     * @return 单片最多转移三次的默认配置
     */
    public static SchedulerSettings defaults() {
        return new SchedulerSettings(Duration.ofSeconds(30), Duration.ofSeconds(10), Duration.ofSeconds(30),
                Duration.ofSeconds(30), Duration.ofSeconds(1), Duration.ofMinutes(5), 100, 3);
    }

    /**
     * 为领取响应与在途心跳交错保留两个心跳周期。
     *
     * @return 未确认领取被收回前的等待时长
     */
    public Duration unconfirmedClaimGrace() {
        return heartbeatInterval.multipliedBy(2);
    }

    /**
     * 为均衡分配预留两个探测周期，随后允许空闲节点补领非广播分片。
     *
     * @return 从分片可领取时刻起算的公平分配窗口
     */
    public Duration workStealingGrace() {
        return pollCheckInterval.multipliedBy(2);
    }

    /**
     * 使用三个心跳周期作为广播规划和领取均衡的活跃窗口。
     *
     * @return 从当前时刻向前回溯的时长
     */
    public Duration activeWorkerWindow() {
        return heartbeatInterval.multipliedBy(3);
    }
}
