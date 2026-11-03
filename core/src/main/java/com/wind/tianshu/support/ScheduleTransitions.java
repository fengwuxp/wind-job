package com.wind.tianshu.support;

import com.wind.tianshu.enums.MisfirePolicy;
import com.wind.tianshu.enums.RunTriggerType;
import com.wind.tianshu.model.JobSchedule;
import com.wind.tianshu.spi.ScheduleCalculator;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;

/**
 * 计划推进纯规则；适配器在原子边界提供游标、阻挡事实及存储时间，并一并保存决策和运行。
 *
 * @author wuxp
 * @since 2026-10-30
 */
@NullMarked
public final class ScheduleTransitions {

    private ScheduleTransitions() {
    }

    /** 内部待受理时点及合并原因；不是独立公共任务或触发实体。 */
    public record Fire(Instant scheduledAt, RunTriggerType trigger) {
    }

    /** 游标、待补偿与本次受理结果必须在同一事务中应用。 */
    public record Decision(Instant nextFireAt, @Nullable Fire pending, @Nullable Fire dispatch) {
    }

    /** 阻挡含未结束运行和未解除执行风险；没有阻挡也不绕过 Store 的其它受理条件。 */
    public static Decision advance(JobSchedule schedule, Instant nextFireAt, @Nullable Fire pending, Instant now,
                                   boolean blocked, ScheduleCalculator calculator) {
        if (nextFireAt.isAfter(now)) {
            if (!blocked && pending != null) {
                return new Decision(nextFireAt, null, pending);
            }
            return new Decision(nextFireAt, pending, null);
        }
        Instant afterFirst = next(calculator, schedule, nextFireAt);
        boolean multipleDue = !afterFirst.isAfter(now);
        Instant latest = nextFireAt;
        if (multipleDue) {
            latest = latestDue(schedule, nextFireAt, now, calculator);
        }
        Instant next = next(calculator, schedule, latest);
        if (blocked) {
            if (schedule.misfirePolicy() == MisfirePolicy.FIRE_ONCE) {
                return new Decision(next, new Fire(latest, RunTriggerType.MISFIRE_BLOCKED), null);
            }
            return new Decision(next, null, null);
        }
        if (multipleDue || pending != null) {
            if (schedule.misfirePolicy() == MisfirePolicy.SKIP) {
                return new Decision(next, null, null);
            }
            RunTriggerType cause = RunTriggerType.MISFIRE_DELAY;
            if (pending != null) {
                // 已经观察到阻挡的合并窗口继续标为阻挡，不猜测期间是否发生进程停机。
                cause = pending.trigger();
            }
            return new Decision(next, null, new Fire(latest, cause));
        }
        return new Decision(next, null, new Fire(latest, RunTriggerType.SCHEDULED));
    }

    /** 严格递增且整秒是推进和二分的前提，适配器违约不能形成无界扫描。 */
    public static Instant next(ScheduleCalculator calculator, JobSchedule schedule, Instant after) {
        Instant next = calculator.next(schedule, after);
        if (next == null || !next.isAfter(after) || next.getNano() != 0) {
            throw new IllegalArgumentException("计划计算必须返回严格递增的整秒时点");
        }
        return next;
    }

    private static Instant latestDue(JobSchedule schedule, Instant first, Instant now, ScheduleCalculator calculator) {
        long low = first.getEpochSecond();
        long high = now.getEpochSecond() + 1;
        while (high - low > 1) {
            long middle = low + (high - low) / 2;
            Instant candidate = next(calculator, schedule, Instant.ofEpochSecond(middle).minusNanos(1));
            if (candidate.isAfter(now)) {
                high = middle;
            } else {
                low = candidate.getEpochSecond();
            }
        }
        return Instant.ofEpochSecond(low);
    }
}
