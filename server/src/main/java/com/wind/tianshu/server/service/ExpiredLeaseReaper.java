package com.wind.tianshu.server.service;

import com.wind.tianshu.core.enums.AttemptStatus;
import com.wind.tianshu.core.enums.JobRunStatus;
import com.wind.tianshu.server.clock.WindAuthoritativeClock;
import com.wind.tianshu.server.domain.Job;
import com.wind.tianshu.server.domain.JobRun;
import com.wind.tianshu.server.store.RunRepository.RunHeader;
import com.wind.tianshu.server.store.ShardRepository.ExpiredLease;
import com.wind.tianshu.server.store.Store;
import org.jspecify.annotations.NullMarked;

import java.time.Instant;
import java.util.List;

/**
 * 多副本各自扫描过期租约。扫描结果只是候选，事务内复核持有者、代次和到期时刻。
 */
@NullMarked
public final class ExpiredLeaseReaper {

    private final Store store;
    private final WindAuthoritativeClock clock;
    private final SchedulerSettings settings;
    private final JobRunCoordinator runs;

    ExpiredLeaseReaper(Store store, WindAuthoritativeClock clock, SchedulerSettings settings,
                       JobRunCoordinator runs) {
        this.store = store;
        this.clock = clock;
        this.settings = settings;
        this.runs = runs;
    }

    /**
     * 逐个结算失联尝试并删除过期进程声明，已被续租或其他副本结算的记录保持不变。
     *
     * @return 本轮确认失联的尝试数
     */
    public int reap() {
        Instant now = clock.now();
        int count = 0;
        for (ExpiredLease lease : store.shards().expired(now, settings.batchSize())) {
            Boolean settled = store.tx().execute(tx -> runs.settle(lease.appCode(), lease.workerId(), lease.attemptId(),
                    AttemptStatus.LOST, false, "租约到期，执行结果未知", List.of()));
            if (Boolean.TRUE.equals(settled)) {
                count++;
            }
        }
        store.workers().deleteStale(now.minus(settings.workerExpiry()));
        for (String runId : store.shards().missingTargets(settings.batchSize())) {
            store.tx().executeWithoutResult(tx -> failMissingTargets(runId));
        }
        return count;
    }

    private void failMissingTargets(String runId) {
        RunHeader observed = store.runs().findHeader(runId).orElse(null);
        if (observed == null || observed.status() != JobRunStatus.RUNNING) {
            return;
        }
        Job job = store.jobs().find(observed.key(), true).orElse(null);
        if (job == null) {
            return;
        }
        JobRun run = runs.requireRun(observed.appCode(), runId, true);
        if (run.status() == JobRunStatus.RUNNING && store.shards().failMissingTargets(runId) > 0) {
            runs.aggregate(job, run, clock.now());
        }
    }
}
