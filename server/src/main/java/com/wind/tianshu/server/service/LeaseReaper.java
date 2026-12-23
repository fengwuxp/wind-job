package com.wind.tianshu.server.service;

import com.wind.tianshu.server.domain.Run;
import com.wind.tianshu.server.domain.Shard;
import com.wind.tianshu.server.domain.enums.AttemptOutcome;
import com.wind.tianshu.server.domain.enums.ShardState;
import com.wind.tianshu.server.store.Store;
import org.jspecify.annotations.NullMarked;

import java.time.Clock;
import java.time.Instant;

/**
 * 周期回收：租约到期的执行按结果未知结算；已取消运行中残留的待领取分片取消；清除长期无心跳的 Worker 记录。
 * 每个 Server 都可以周期执行，所有变化都以条件更新完成，并发执行是安全的。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public final class LeaseReaper {

    private static final String LEASE_EXPIRED = "租约到期前未收到心跳或回报";

    private final Store store;

    private final RunOperations operations;

    private final Clock clock;

    private final SchedulerSettings settings;

    public LeaseReaper(Store store, Clock clock, SchedulerSettings settings) {
        this.store = store;
        this.operations = new RunOperations(store);
        this.clock = clock;
        this.settings = settings;
    }

    /**
     * 执行一轮回收。
     *
     * @return 本轮结算或取消的分片数
     */
    public int reap() {
        Instant now = clock.instant();
        int reaped = 0;
        for (Shard expired : store.shards().findLeaseExpired(now, settings.batchSize())) {
            Boolean settled = store.tx().execute(status -> operations.settle(expired.runId(), expired.shardIndex(),
                    shard -> shard.attemptNo() == expired.attemptNo() && shard.isLeaseExpired(now),
                    AttemptOutcome.LOST, false, LEASE_EXPIRED, now));
            if (Boolean.TRUE.equals(settled)) {
                reaped++;
            }
        }
        for (Shard pending : store.shards().findPendingOfCancelledRuns(settings.batchSize())) {
            Boolean cancelled = store.tx().execute(status -> cancelPending(pending, now));
            if (Boolean.TRUE.equals(cancelled)) {
                reaped++;
            }
        }
        store.workers().deleteStale(now.minus(settings.workerExpiry()));
        return reaped;
    }

    private boolean cancelPending(Shard pending, Instant now) {
        Run run = store.runs().findForUpdate(pending.runId()).orElse(null);
        Shard current = store.shards().find(pending.runId(), pending.shardIndex()).orElse(null);
        if (run == null || current == null || current.state() != ShardState.PENDING) {
            return false;
        }
        if (!store.shards().update(current, current.cancelPending())) {
            return false;
        }
        operations.refreshRunState(run, now);
        return true;
    }
}
