package com.wind.tianshu.server.service;

import com.wind.tianshu.server.domain.Job;
import com.wind.tianshu.server.domain.Run;
import com.wind.tianshu.server.domain.enums.OverlapPolicy;
import com.wind.tianshu.server.domain.enums.TriggerType;
import com.wind.tianshu.server.store.Store;
import org.jspecify.annotations.NullMarked;

import java.time.Clock;
import java.time.Instant;
import java.util.List;

/**
 * 计划触发。每个 Server 都可以周期执行，不需要选主：以版本为条件推进任务的下一个计划时刻，
 * 只有推进成功的一方创建运行；运行的触发去重键再兜底一次。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public final class ScheduleTrigger {

    private final Store store;

    private final RunOperations operations;

    private final Clock clock;

    private final SchedulerSettings settings;

    public ScheduleTrigger(Store store, Clock clock, SchedulerSettings settings) {
        this.store = store;
        this.operations = new RunOperations(store);
        this.clock = clock;
        this.settings = settings;
    }

    /**
     * 处理一批到期任务，每个任务一个事务。
     *
     * @return 本轮创建的运行数
     */
    public int fireDue() {
        Instant now = clock.instant();
        List<Job> due = store.jobs().findDue(now, settings.batchSize());
        int fired = 0;
        for (Job job : due) {
            Boolean created = store.tx().execute(status -> fire(job, now));
            if (Boolean.TRUE.equals(created)) {
                fired++;
            }
        }
        return fired;
    }

    private boolean fire(Job job, Instant now) {
        Job.FirePlan plan = job.planFire(now, settings.misfireThreshold());
        if (!store.jobs().update(plan.advanced(), now)) {
            // 其他 Server 已处理本次触发，或任务刚被修改。
            return false;
        }
        Instant scheduled = plan.scheduledTime();
        if (scheduled == null) {
            return false;
        }
        if (job.config().overlap() == OverlapPolicy.SKIP && store.runs().hasRunning(job.key())) {
            return false;
        }
        operations.launch(job.key(), job.config(), TriggerType.SCHEDULED, Run.scheduledTriggerKey(scheduled),
                scheduled, null, null, now);
        return true;
    }
}
