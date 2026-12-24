package com.wind.tianshu.server.clock;

import org.jspecify.annotations.NullMarked;

import java.time.Instant;

/**
 * 无主多副本集群共享的权威时间源抽象。
 *
 * <p>职责与一致性边界：
 * <ul>
 *   <li>为计划到期扫描、分片可领取判定、租约授予/续租以及失联过期回收提供统一的时间基准，消除多 Server Pod 间本地时钟漂移导致的提前抢占或误判失联；</li>
 *   <li>生产环境默认由 {@link DbCalibratedClock} 基于共享数据库毫秒时钟加本地单调 {@code System.nanoTime()} 周期校准，单次取时无网络或 SQL 开销；</li>
 *   <li>确定性并发与故障注入测试可注入受控的虚拟时间源。</li>
 * </ul>
 */
@NullMarked
@FunctionalInterface
public interface WindAuthoritativeClock {

    /**
     * 获取当前调度与租约裁决应使用的权威时刻。
     *
     * @return 毫秒精度的权威当前时间
     */
    Instant now();
}
