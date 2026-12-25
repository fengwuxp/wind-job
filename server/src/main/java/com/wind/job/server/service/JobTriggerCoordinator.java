package com.wind.job.server.service;

import com.wind.job.core.definition.WindJobDefinition;
import com.wind.job.core.protocol.ProtocolPreconditions;
import com.wind.job.core.protocol.WindProtocolException;
import com.wind.job.server.clock.WindAuthoritativeClock;
import com.wind.job.server.domain.Job;
import com.wind.job.server.domain.JobKey;
import com.wind.job.server.spi.WindJobTriggerStrategy;
import com.wind.job.server.store.Store;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.dao.DuplicateKeyException;

import java.time.Instant;
import java.util.Objects;

/**
 * 维护定义和计划游标。每个副本可独立扫描，同一计划点只能由推进成功的事务发出。
 */
@NullMarked
public final class JobTriggerCoordinator {

    private final Store store;
    private final WindAuthoritativeClock clock;
    private final WindJobTriggerStrategy strategy;
    private final SchedulerSettings settings;
    private final JobRunCoordinator runs;

    JobTriggerCoordinator(Store store, WindAuthoritativeClock clock, WindJobTriggerStrategy strategy,
                          SchedulerSettings settings, JobRunCoordinator runs) {
        this.store = store;
        this.clock = clock;
        this.strategy = strategy;
        this.settings = settings;
        this.runs = runs;
    }

    /**
     * 每个到期任务单独提交，扫描结果过时则放弃该计划点。
     *
     * @return 本轮创建的运行数
     */
    public int fireDue() {
        Instant now = clock.now();
        int fired = 0;
        for (Job due : store.jobs().findDue(now, settings.batchSize())) {
            Boolean created = store.tx().execute(tx -> fire(due, now));
            if (Boolean.TRUE.equals(created)) {
                fired++;
            }
        }
        return fired;
    }

    private boolean fire(Job due, Instant now) {
        Job current = store.jobs().find(due.key(), true).orElse(null);
        if (current == null || current.version() != due.version() || !Objects.equals(due.nextTriggerAt(), current.nextTriggerAt())) {
            return false;
        }
        Job.Plan plan = current.evaluate(strategy, now, settings.misfireThreshold(), store.runs().hasRunning(due.key()));
        return runs.advance(current, plan, now);
    }

    Job save(String app, WindJobDefinition definition, boolean overwrite, @Nullable Long expectedVersion) {
        return save(ProtocolPreconditions.DEFAULT_NAMESPACE, app, definition, overwrite, expectedVersion);
    }

    Job save(String namespace, String app, WindJobDefinition definition, boolean overwrite,
             @Nullable Long expectedVersion) {
        JobKey key = new JobKey(namespace, app, definition.jobCode());
        Job current = store.jobs().find(key, true).orElse(null);
        if (current == null) {
            if (expectedVersion != null && expectedVersion != 0) {
                throw WindProtocolException.versionConflict();
            }
            Job initial = Job.configure(key, definition, 1, false, strategy, clock.now());
            try {
                store.jobs().insert(initial);
                return initial;
            } catch (DuplicateKeyException race) {
                // 多实例首次注册同一任务，由主键裁决后再按覆盖策略处理。
                current = store.jobs().find(key, true).orElseThrow(() -> race);
            }
        }
        if (expectedVersion != null && expectedVersion != current.version()) {
            throw WindProtocolException.versionConflict();
        }
        if (!overwrite || current.definition().equals(definition)) {
            return current;
        }
        return replace(current, definition);
    }

    Job replace(Job current, WindJobDefinition definition) {
        JobKey key = current.key();
        Job changed = Job.configure(key, definition, current.version() + 1, store.runs().hasRunning(key),
                strategy, clock.now());
        if (!store.jobs().replace(changed, current.version())) {
            throw WindProtocolException.versionConflict();
        }
        return changed;
    }
}
