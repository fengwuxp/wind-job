package com.wind.tianshu.server.domain;

import com.wind.tianshu.server.domain.enums.MisfirePolicy;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JobTests {

    private static final JobKey KEY = new JobKey("order", "settle");

    private static final Duration THRESHOLD = Duration.ofSeconds(30);

    /**
     * 每分钟整点执行的任务，从 10:00:30 开始计算，下一个计划时刻是 10:01:00。
     */
    @Test
    void testCreateEnabledComputesNextFireTime() {
        Job job = Job.create(KEY, everyMinute(MisfirePolicy.FIRE_ONCE), true, at("10:00:30"));

        assertEquals(at("10:01:00"), job.nextFireTime());
    }

    /**
     * 停用的任务和只能手动触发的任务没有下一个计划时刻。
     */
    @Test
    void testDisabledOrManualJobHasNoNextFireTime() {
        Job disabled = Job.create(KEY, everyMinute(MisfirePolicy.FIRE_ONCE), false, at("10:00:30"));
        Job manual = Job.create(KEY, JobConfig.builder("settle").build(), true, at("10:00:30"));

        assertNull(disabled.nextFireTime());
        assertNull(manual.nextFireTime());
        assertFalse(manual.isDue(at("23:59:59")));
    }

    /**
     * 偏差在阈值内正常触发，计划时刻保持原值，下一个计划时刻推进一分钟。
     */
    @Test
    void testPlanFireOnTime() {
        Job job = Job.create(KEY, everyMinute(MisfirePolicy.SKIP), true, at("10:00:30"));

        Job.FirePlan plan = job.planFire(at("10:01:05"), THRESHOLD);

        assertEquals(at("10:01:00"), plan.scheduledTime());
        assertEquals(at("10:02:00"), plan.advanced().nextFireTime());
    }

    /**
     * 错过多次触发时，FIRE_ONCE 只补跑最早的一次，并从当前时刻计算下一次。
     */
    @Test
    void testPlanFireWithMisfireFiresOnce() {
        Job job = Job.create(KEY, everyMinute(MisfirePolicy.FIRE_ONCE), true, at("10:00:30"));

        Job.FirePlan plan = job.planFire(at("10:05:10"), THRESHOLD);

        assertEquals(at("10:01:00"), plan.scheduledTime());
        assertEquals(at("10:06:00"), plan.advanced().nextFireTime());
    }

    /**
     * 错过触发时，SKIP 不创建运行，只推进下一个计划时刻。
     */
    @Test
    void testPlanFireWithMisfireSkips() {
        Job job = Job.create(KEY, everyMinute(MisfirePolicy.SKIP), true, at("10:00:30"));

        Job.FirePlan plan = job.planFire(at("10:05:10"), THRESHOLD);

        assertNull(plan.scheduledTime());
        assertEquals(at("10:06:00"), plan.advanced().nextFireTime());
    }

    /**
     * 未到期的任务不能计算触发计划。
     */
    @Test
    void testPlanFireWithNotDueThrows() {
        Job job = Job.create(KEY, everyMinute(MisfirePolicy.SKIP), true, at("10:00:30"));

        assertThrows(IllegalStateException.class, () -> job.planFire(at("10:00:59"), THRESHOLD));
    }

    /**
     * 重新启用从当前时刻开始计算，停用期间错过的触发不补跑。
     */
    @Test
    void testEnableAfterDisableStartsFromNow() {
        Job job = Job.create(KEY, everyMinute(MisfirePolicy.FIRE_ONCE), true, at("10:00:30")).disable();

        Job enabled = job.enable(at("12:30:10"));

        assertTrue(enabled.enabled());
        assertEquals(at("12:31:00"), enabled.nextFireTime());
    }

    private static JobConfig everyMinute(MisfirePolicy misfire) {
        return JobConfig.builder("settle").cron("0 * * * * *").zoneId(ZoneOffset.UTC).misfire(misfire).build();
    }

    private static Instant at(String time) {
        return Instant.parse("2026-12-23T" + time + "Z");
    }
}
