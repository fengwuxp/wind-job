package com.wind.tianshu.spi;

import com.wind.tianshu.model.JobSchedule;
import org.jspecify.annotations.NullMarked;

import java.time.Instant;

/**
 * 计划时间计算边界。由组装层注入 Store 适配，core 不依赖具体解析器或机器时钟。
 *
 * @author wuxp
 * @since 2026-10-30
 */
@NullMarked
@FunctionalInterface
public interface ScheduleCalculator {

    /**
     * 返回严格晚于 after 的下一个计划 Instant，精度为整秒；必须遵守既定 Cron 和 DST 语义。
     *
     * @throws IllegalArgumentException 表达式无效、没有未来时点或无法计算；调用方不得忽略为无任务
     */
    Instant next(JobSchedule schedule, Instant after);
}
