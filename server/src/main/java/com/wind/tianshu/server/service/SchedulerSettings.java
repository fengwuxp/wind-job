package com.wind.tianshu.server.service;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;

/**
 * 调度运行参数。
 *
 * @param leaseDuration     分片租约有效期，到期后由下一轮回收判定为结果未知
 * @param heartbeatInterval Worker 心跳间隔，租约时长至少覆盖三个心跳周期
 * @param misfireThreshold  触发偏差的容忍阈值，超过视为错过触发
 * @param maxPollWait       长轮询的最长挂起时长
 * @param pollCheckInterval 有挂起轮询时跨副本探测就绪分片的间隔
 * @param workerExpiry      失联节点保留时长，实际取配置值与三个心跳周期中的较大值
 * @param batchSize         触发与回收循环每轮处理的最大条数
 * @param maxFailovers      每片允许的失联转移次数，不影响主动归还
 * @param historyRetention  已终结运行（含分片、尝试日志）与操作审计的保留时长，为空表示不自动清理
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record SchedulerSettings(Duration leaseDuration, Duration heartbeatInterval, Duration misfireThreshold,
                                Duration maxPollWait, Duration pollCheckInterval, Duration workerExpiry,
                                int batchSize, int maxFailovers, @Nullable Duration historyRetention) {

    /**
     * 默认保留最近 7 天的已终结运行、尝试日志及操作审计记录。
     */
    public static final Duration DEFAULT_HISTORY_RETENTION = Duration.ofDays(7);

    public SchedulerSettings(Duration leaseDuration, Duration heartbeatInterval, Duration misfireThreshold,
                             Duration maxPollWait, Duration pollCheckInterval, Duration workerExpiry,
                             int batchSize, int maxFailovers) {
        this(leaseDuration, heartbeatInterval, misfireThreshold, maxPollWait, pollCheckInterval, workerExpiry,
                batchSize, maxFailovers, DEFAULT_HISTORY_RETENTION);
    }

    public SchedulerSettings {
        if (heartbeatInterval.toMillis() < 1 || pollCheckInterval.toMillis() < 1 || workerExpiry.toMillis() < 1) {
            throw new IllegalArgumentException("心跳、探测与节点保留时间必须至少为 1 毫秒");
        }
        Duration activeWindow = heartbeatInterval.multipliedBy(3);
        if (leaseDuration.compareTo(activeWindow) < 0) {
            throw new IllegalArgumentException("租约时长至少应为心跳间隔的 3 倍");
        }
        if (workerExpiry.compareTo(activeWindow) < 0) {
            workerExpiry = activeWindow;
        }
        if (misfireThreshold.isNegative() || maxPollWait.isNegative() || maxFailovers < 0) {
            throw new IllegalArgumentException("容忍窗口、等待时长和转移上限不能为负");
        }
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize 必须大于 0");
        }
        if (historyRetention != null && historyRetention.toMillis() < 1) {
            throw new IllegalArgumentException("historyRetention 必须至少为 1 毫秒，或设为 null 表示禁用自动清理");
        }
    }

    /**
     * 使用 30 秒租约、10 秒心跳与 7 天历史留存期，每秒检查一次调度库。
     *
     * @return 单片最多转移三次的默认配置
     */
    public static SchedulerSettings defaults() {
        return new SchedulerSettings(Duration.ofSeconds(30), Duration.ofSeconds(10), Duration.ofSeconds(30),
                Duration.ofSeconds(30), Duration.ofSeconds(1), Duration.ofMinutes(5), 100, 3, DEFAULT_HISTORY_RETENTION);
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
