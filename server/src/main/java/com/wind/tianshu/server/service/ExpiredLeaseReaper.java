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

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * 多副本各自扫描过期租约与过期历史记录。租约扫描结果只是候选，事务内复核持有者、代次和到期时刻。
 * 历史清理仅针对已终结的不可变运行及过期审计，按有界小批次独立提交。
 */
@NullMarked
public final class ExpiredLeaseReaper {

    private static final int MAX_PURGE_BATCHES = 10;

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

    /**
     * 按完成时间清理终态运行及其分片、尝试和日志，按创建时间独立清理操作审计。
     *
     * <p>由调度循环在事务外调用。运行与审计各最多处理 {@value #MAX_PURGE_BATCHES} 批，跳过已锁记录。
     * 每批在同一事务中锁定并删除，失败时回滚该批并向调用方传播异常，已提交批次保持生效。
     * 运行中的任务和恰好位于留存边界的记录均保留。
     *
     * @return 本轮实际清理的过期终态运行数（禁用自动清理时返回 0）
     */
    public int purgeHistory() {
        Duration retention = settings.historyRetention();
        if (retention == null) {
            return 0;
        }
        Instant cutoff = clock.now().minus(retention);
        int batchSize = settings.batchSize();
        int removedRuns = 0;
        for (int round = 0; round < MAX_PURGE_BATCHES; round++) {
            int deleted = store.tx().execute(tx -> {
                List<String> runIds = store.runs().lockExpiredCompletedIds(cutoff, batchSize);
                store.attempts().deleteByRunIds(runIds);
                store.shards().deleteByRunIds(runIds);
                return store.runs().deleteCompletedByIds(runIds);
            });
            removedRuns += deleted;
            if (deleted < batchSize) {
                break;
            }
        }
        for (int round = 0; round < MAX_PURGE_BATCHES; round++) {
            int deletedAudits = store.tx().execute(tx -> store.audits().deleteExpired(cutoff, batchSize));
            if (deletedAudits < batchSize) {
                break;
            }
        }
        return removedRuns;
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
        JobRun run = store.runs().find(runId, true).orElse(null);
        if (run == null || run.status() != JobRunStatus.RUNNING) {
            return;
        }
        if (store.shards().failMissingTargets(runId) > 0) {
            runs.aggregate(job, run, clock.now());
        }
    }
}
