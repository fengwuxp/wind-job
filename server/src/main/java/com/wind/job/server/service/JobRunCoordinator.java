package com.wind.job.server.service;

import com.wind.job.core.definition.WindJobDefinition;
import com.wind.job.core.definition.WindJobDispatch.PlannedSlice;
import com.wind.job.core.enums.AttemptStatus;
import com.wind.job.core.enums.DispatchMode;
import com.wind.job.core.enums.JobRunStatus;
import com.wind.job.core.enums.ShardStatus;
import com.wind.job.core.enums.TriggerType;
import com.wind.job.core.protocol.ProtocolPreconditions;
import com.wind.job.core.protocol.ShardAttemptId;
import com.wind.job.core.protocol.WindProtocolException;
import com.wind.job.server.clock.WindAuthoritativeClock;
import com.wind.job.server.domain.Job;
import com.wind.job.server.domain.JobKey;
import com.wind.job.server.domain.JobRun;
import com.wind.job.server.domain.ShardTask;
import com.wind.job.server.domain.WorkerNode;
import com.wind.job.server.observability.AsyncAlertDispatcher;
import com.wind.job.server.observability.ServerMetrics;
import com.wind.job.server.spi.JobAlertEvent;
import com.wind.job.server.spi.WindJobTriggerStrategy;
import com.wind.job.server.store.AttemptRepository.FailedAttemptCause;
import com.wind.job.server.store.RunRepository.RunHeader;
import com.wind.job.server.store.Store;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * 任务运行生命周期协调器：在调用方事务内负责分片规划、运行创建、分片结算以及运行终态聚合。
 * 所有可能终结运行的入口统一按 {@code Job → JobRun → ShardTask} 顺序取锁，杜绝死锁与并发末片漏聚合。
 */
@NullMarked
final class JobRunCoordinator {

    private final Store store;
    private final WindAuthoritativeClock clock;
    private final WindJobTriggerStrategy strategy;
    private final SchedulerSettings settings;
    private final WindJobLongPollBroker broker;
    private final ServerMetrics metrics;
    private final AsyncAlertDispatcher alerts;

    JobRunCoordinator(Store store, WindAuthoritativeClock clock, WindJobTriggerStrategy strategy,
                      SchedulerSettings settings, WindJobLongPollBroker broker,
                      ServerMetrics metrics, AsyncAlertDispatcher alerts) {
        this.store = store;
        this.clock = clock;
        this.strategy = strategy;
        this.settings = settings;
        this.broker = broker;
        this.metrics = metrics;
        this.alerts = alerts;
    }

    List<PlannedSlice> planSlices(String namespace, String app, WindJobDefinition definition, Instant now) {
        List<String> targets = List.of();
        if (definition.dispatch().mode() == DispatchMode.BROADCAST) {
            targets = broadcastTargets(namespace, app, definition.handlerName(), now);
        }
        return definition.dispatch().planSlices(targets);
    }

    /**
     * 广播创建与定向重投共用同一命名空间、应用、活跃窗口和处理器能力判断。
     *
     * @param namespace   所属命名空间
     * @param app         所属应用
     * @param handlerName 冻结定义中的处理器
     * @param now         规划时刻
     * @return 按节点标识排序的可执行目标
     */
    List<String> broadcastTargets(String namespace, String app, String handlerName, Instant now) {
        return store.workers().active(namespace, app, now.minus(settings.activeWorkerWindow())).stream()
                .filter(node -> node.handlers().contains(handlerName))
                .map(WorkerNode::workerId).toList();
    }

    void create(JobRun run, List<PlannedSlice> slices, Instant availableAt) {
        if (slices.isEmpty()) {
            throw WindProtocolException.conflict("没有可执行的目标分片");
        }
        store.runs().insert(run);
        store.shards().insertAll(run, slices.stream()
                .map(slice -> ShardTask.pending(run.runId(), slice, availableAt)).toList());
        boolean readyNow = !availableAt.isAfter(run.createdAt());
        afterCommit(() -> {
            metrics.recordRunStarted(run.triggerType());
            if (readyNow) {
                broker.notifyReady(run.namespace(), run.appCode(), run.definition().handlerName());
            }
        });
    }

    /**
     * 同一副本只在事务提交后异步唤醒等待者，回滚时不发布就绪信号。
     *
     * @param notification 不执行数据库操作的本地通知
     */
    static void afterCommit(Runnable notification) {
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                notification.run();
            }
        });
    }

    boolean advance(Job job, Job.Plan plan, Instant now) {
        Instant scheduledAt = plan.scheduledAt();
        List<PlannedSlice> slices = List.of();
        if (scheduledAt != null) {
            slices = planSlices(job.key().namespace(), job.key().appCode(), job.definition(), now);
            if (slices.isEmpty() && strategy.isCompletionBased(job.definition().trigger())) {
                // 广播没有目标时不会产生完成事件，延迟计划必须自行推进。
                plan = new Job.Plan(strategy.nextTriggerTime(job.definition().trigger(), now), null, null);
            }
        }
        if (!store.jobs().advance(job, plan) || scheduledAt == null || slices.isEmpty()) {
            return false;
        }
        String triggerKey = "S:" + scheduledAt.toEpochMilli();
        if (store.runs().findByTriggerKey(job.key(), triggerKey).isPresent()) {
            return false;
        }
        JobRun run = JobRun.start(job.key().namespace(), job.key().appCode(), job.definition(),
                TriggerType.SCHEDULED, triggerKey, scheduledAt, now, null);
        create(run, slices, now);
        return true;
    }

    JobRun requireRun(String namespace, String app, String runId, boolean lock) {
        ProtocolPreconditions.requireNamespace(namespace);
        JobKey.validate(app, "appCode");
        return store.runs().find(runId, lock)
                .filter(run -> run.namespace().equals(namespace) && run.appCode().equals(app))
                .orElseThrow(() -> WindProtocolException.notFound("运行不存在"));
    }

    RunHeader requireRunHeader(String namespace, String app, String runId) {
        ProtocolPreconditions.requireNamespace(namespace);
        JobKey.validate(app, "appCode");
        return store.runs().findHeader(runId)
                .filter(header -> header.namespace().equals(namespace) && header.appCode().equals(app))
                .orElseThrow(() -> WindProtocolException.notFound("运行不存在"));
    }

    Job lockJob(JobKey key) {
        return store.jobs().find(key, true).orElseThrow(() -> WindProtocolException.notFound("任务不存在"));
    }

    /**
     * 按任务、运行和分片顺序取锁。回收器必须在锁内确认租约到期，持有者真实回报则按命名空间、应用、持有者和代次裁决。
     *
     * @param namespace    所属命名空间
     * @param app          所属应用
     * @param workerId     租约持有者
     * @param attemptId    分片尝试身份
     * @param reported     真实回报或回收器扫描出的 LOST
     * @param retryable    业务失败是否允许重试
     * @param errorMessage 尝试错误摘要
     * @param logs         尾批日志
     * @return 若代次已失效或待回收的租约已续期，返回 false
     */
    boolean settle(String namespace, String app, String workerId, ShardAttemptId attemptId, AttemptStatus reported,
                   boolean retryable, @Nullable String errorMessage, List<String> logs) {
        RunHeader observed = store.runs().findHeader(attemptId.runId()).orElse(null);
        if (observed == null || observed.status() != JobRunStatus.RUNNING
                || !observed.namespace().equals(namespace) || !observed.appCode().equals(app)) {
            return false;
        }
        Job job = store.jobs().find(observed.key(), true).orElse(null);
        if (job == null) {
            return false;
        }
        // 等待任务锁期间，另一个副本可能已结算并清理该运行。旧代次仍应收到围栏指令。
        JobRun run = store.runs().find(attemptId.runId(), true).orElse(null);
        if (run == null || run.status() != JobRunStatus.RUNNING) {
            return false;
        }
        ShardTask held = store.shards().lock(attemptId).orElse(null);
        if (held == null || !workerId.equals(held.leaseOwner())) {
            return false;
        }
        // 时间必须在取锁后读取，否则等待锁期间已续租或到期的尝试可能被错误结算。
        Instant now = clock.now();
        if (reported == AttemptStatus.LOST) {
            Instant expiry = held.leaseExpireAt();
            if (expiry == null || now.isBefore(expiry)) {
                return false;
            }
        }
        AttemptStatus result = held.resolveCompletionStatus(reported, now, run.cancelRequestedAt());
        ShardTask next = held.settle(result, retryable, run.cancelRequestedAt() != null,
                run.definition().retryPolicy(), settings.maxFailovers(), now);
        if (!store.shards().release(held, next)) {
            return false;
        }
        if (!logs.isEmpty()) {
            store.attempts().appendLogs(Map.of(attemptId, logs));
        }
        store.attempts().finish(attemptId, result, errorMessage, now);
        JobAlertEvent lostAlert = null;
        if (result == AttemptStatus.LOST && alerts.isEnabled()) {
            String traceId = store.attempts().findTraceId(attemptId).orElse(null);
            lostAlert = JobAlertEvent.attemptLost(run.namespace(), run.appCode(), run.definition().jobCode(),
                    run.runId(), run.triggerType(), attemptId.shardIndex(), attemptId.attemptEpoch(),
                    workerId, traceId, errorMessage, now);
        }
        JobAlertEvent alertToPublish = lostAlert;
        afterCommit(() -> {
            metrics.recordAttemptCompleted(result);
            if (alertToPublish != null) {
                alerts.publish(alertToPublish);
            }
        });
        if (reported == AttemptStatus.WORKER_SHUTDOWN) {
            // 聚合可能立即补发缓冲广播，必须在取目标快照前排除正在退出的进程。
            store.workers().remove(run.namespace(), run.appCode(), workerId);
        }
        if (next.status() != ShardStatus.PENDING) {
            aggregate(job, run, now);
        } else if (!next.availableAt().isAfter(now)) {
            afterCommit(() -> broker.notifyReady(run.namespace(), run.appCode(), run.definition().handlerName()));
        }
        return true;
    }

    void aggregate(Job job, JobRun run, Instant now) {
        JobRun settled = run.aggregate(store.shards().states(run.runId()), now);
        if (settled.status() == JobRunStatus.RUNNING) {
            return;
        }
        store.runs().update(settled);
        JobRunStatus finalStatus = settled.status();
        JobAlertEvent failureAlert = null;
        if (finalStatus == JobRunStatus.FAILED && alerts.isEnabled()) {
            failureAlert = JobAlertEvent.runFailed(settled.namespace(), settled.appCode(),
                    settled.definition().jobCode(), settled.runId(), settled.triggerType(),
                    resolveRunFailureReason(settled.runId()), now);
        }
        JobAlertEvent alertToPublish = failureAlert;
        afterCommit(() -> {
            metrics.recordRunCompleted(finalStatus);
            if (alertToPublish != null) {
                alerts.publish(alertToPublish);
            }
        });
        Job.Plan plan = job.afterCompletion(strategy, now);
        if (plan != null && !store.runs().hasRunning(job.key())) {
            advance(job, plan, now);
        }
    }

    private String resolveRunFailureReason(String runId) {
        FailedAttemptCause cause = store.attempts().findLatestFailedShardCause(runId).orElse(null);
        if (cause == null) {
            return "广播目标节点在领取前离线";
        }
        if (cause.errorMessage() != null && !cause.errorMessage().isBlank()) {
            return cause.errorMessage();
        }
        if (cause.status() == AttemptStatus.TIMED_OUT) {
            return "分片执行超时 (TIMED_OUT)";
        }
        if (cause.status() == AttemptStatus.WORKER_SHUTDOWN) {
            return "节点停机归还且未允许故障转移 (WORKER_SHUTDOWN)";
        }
        return "分片终结为失败 (" + cause.status().name() + ")";
    }
}
