package com.wind.tianshu.server.scheduling;

import com.wind.tianshu.model.JobSchedule;
import com.wind.tianshu.spi.ScheduleCalculator;
import org.jspecify.annotations.NullMarked;
import org.springframework.scheduling.support.CronExpression;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;

/**
 * 六字段 Cron 适配，使用 Spring 的时间计算工具，不启动 Spring 容器或调度引擎。
 * 月日和星期同时指定时须同时满足；星期为 0—6，7 同样表示周日；L/W/# 按该解析器语义。
 *
 * @author wuxp
 * @since 2026-10-30
 */
@NullMarked
public final class SpringCronScheduleCalculator implements ScheduleCalculator {

    @Override
    public Instant next(JobSchedule schedule, Instant after) {
        ZonedDateTime next = CronExpression.parse(schedule.cron()).next(after.atZone(ZoneId.of(schedule.zoneId())));
        if (next == null) {
            throw new IllegalArgumentException("计划没有可计算的未来时点");
        }
        return next.toInstant();
    }
}
