package com.wind.job.server.service;

import com.wind.job.core.enums.AttemptStatus;
import com.wind.job.core.protocol.AttemptLogBatch;
import com.wind.job.core.protocol.JobRegistration;
import com.wind.job.core.protocol.ShardAttemptDirective;
import com.wind.job.core.protocol.ShardAttemptId;
import com.wind.job.core.protocol.ShardExecutionTask;
import com.wind.job.core.protocol.WindProtocolException;
import com.wind.job.core.protocol.WorkerCompleteRequest;
import com.wind.job.core.protocol.WorkerHeartbeatRequest;
import com.wind.job.core.protocol.WorkerHeartbeatResponse;
import com.wind.job.core.protocol.WorkerPollRequest;
import com.wind.job.core.protocol.WorkerPollResponse;
import com.wind.job.core.protocol.WorkerRegisterRequest;
import com.wind.job.core.protocol.WorkerRegisterResponse;
import com.wind.job.core.protocol.enums.AttemptDirective;
import com.wind.job.server.clock.WindAuthoritativeClock;
import com.wind.job.server.domain.ShardTask;
import com.wind.job.server.domain.TaskAttempt;
import com.wind.job.server.domain.WorkerNode;
import com.wind.job.server.observability.AsyncAlertDispatcher;
import com.wind.job.server.observability.ServerMetrics;
import com.wind.job.server.spi.JobAlertEvent;
import com.wind.job.server.spi.WindShardAllocationStrategy;
import com.wind.job.server.spi.WindShardAllocationStrategy.CandidateShard;
import com.wind.job.server.spi.WindShardAllocationStrategy.ClusterLoadSnapshot;
import com.wind.job.server.spi.WindShardAllocationStrategy.PollingWorker;
import com.wind.job.server.store.AttemptRepository;
import com.wind.job.server.store.ShardRepository.Candidate;
import com.wind.job.server.store.Store;
import org.jspecify.annotations.NullMarked;

import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Worker 四原语的事务边界。节点行按 {@code (namespace, appCode, workerId)} 串行化同进程的容量判断，代次和持有者共同隔离旧执行。
 * 每次领取只做一次短事务尝试，等待和唤醒交给长轮询协调器。
 */
@NullMarked
public final class ShardLeaseCoordinator {

    private final Store store;
    private final WindAuthoritativeClock clock;
    private final SchedulerSettings settings;
    private final WindShardAllocationStrategy allocation;
    private final JobTriggerCoordinator triggers;
    private final JobRunCoordinator runs;
    private final WindJobLongPollBroker broker;
    private final ServerMetrics metrics;
    private final AsyncAlertDispatcher alerts;

    ShardLeaseCoordinator(Store store, WindAuthoritativeClock clock, SchedulerSettings settings,
                          WindShardAllocationStrategy allocation, JobTriggerCoordinator triggers,
                          JobRunCoordinator runs, WindJobLongPollBroker broker,
                          ServerMetrics metrics, AsyncAlertDispatcher alerts) {
        this.store = store;
        this.clock = clock;
        this.settings = settings;
        this.allocation = allocation;
        this.triggers = triggers;
        this.runs = runs;
        this.broker = broker;
        this.metrics = metrics;
        this.alerts = alerts;
    }

    /**
     * 原子同步节点声明与代码任务。相同定义的重复注册保留版本和计划游标。
     *
     * @param request 当前进程的命名空间、应用、处理器与允许同步的定义
     * @return 本集群心跳间隔及租约时长
     * @throws IllegalArgumentException 同步重复任务或引用未声明的处理器
     */
    public WorkerRegisterResponse register(WorkerRegisterRequest request) {
        WorkerNode node = new WorkerNode(request.namespace(), request.appCode(), request.workerId(),
                request.handlers(), request.capacity(), clock.now());
        List<JobRegistration> entries = request.jobs().stream()
                .sorted(Comparator.comparing(entry -> entry.definition().jobCode())).toList();
        store.tx().executeWithoutResult(tx -> {
            store.apps().ensurePresent(node.namespace(), node.appCode(), node.lastHeartbeatAt());
            store.workers().save(node);
            Set<String> codes = new HashSet<>();
            for (JobRegistration entry : entries) {
                if (!node.handlers().contains(entry.definition().handlerName()) || !codes.add(entry.definition().jobCode())) {
                    throw new IllegalArgumentException("同步任务重复或未声明对应处理器");
                }
                triggers.save(node.namespace(), node.appCode(), entry.definition(), entry.overwrite(), null);
            }
        });
        return new WorkerRegisterResponse(settings.heartbeatInterval().toMillis(), settings.leaseDuration().toMillis());
    }

    /**
     * 按当前空闲槽位尝试一次领取，忽略请求中的等待时长。
     *
     * @param request 进程身份与可接收分片数
     * @return 本次取得的租约，未命中时立即返回空列表
     * @throws WindProtocolException 进程未注册或已被清理
     */
    public WorkerPollResponse tryClaim(WorkerPollRequest request) {
        return tryClaim(request, handlers -> {});
    }

    /**
     * 在查询候选之前将本次锁定的处理器快照交给长轮询协调器，避免挂起时再次访问节点表。
     *
     * @param request  本次领取请求
     * @param handlers 只记录节点能力的非阻塞回调
     * @return 本次短事务授予的租约
     * @throws WindProtocolException 进程未注册或已被清理
     */
    WorkerPollResponse tryClaim(WorkerPollRequest request, Consumer<Set<String>> handlers) {
        return store.tx().execute(tx -> {
            WorkerNode node = store.workers().lock(request.namespace(), request.appCode(), request.workerId())
                    .orElseThrow(WindProtocolException::workerUnregistered);
            handlers.accept(node.handlers());
            return new WorkerPollResponse(claim(request, node));
        });
    }

    private List<ShardExecutionTask> claim(WorkerPollRequest request, WorkerNode node) {
        Instant now = clock.now();
        int limit = Math.max(settings.batchSize(), Math.min(request.maxShards(), node.capacity()));
        List<Candidate> candidates = store.shards().candidates(node, now, limit);
        if (candidates.isEmpty()) {
            return List.of();
        }
        List<WorkerNode> active = store.workers().active(node.namespace(), node.appCode(),
                now.minus(settings.activeWorkerWindow()));
        Map<String, Integer> activeByHandler = new HashMap<>();
        int matchingWorkers = 0;
        for (WorkerNode worker : active) {
            boolean sharesAnyHandler = false;
            for (String handler : worker.handlers()) {
                activeByHandler.merge(handler, 1, Integer::sum);
                if (node.handlers().contains(handler)) {
                    sharesAnyHandler = true;
                }
            }
            if (sharesAnyHandler) {
                matchingWorkers++;
            }
        }
        ClusterLoadSnapshot load = store.shards().load(node.namespace(), node.appCode(), matchingWorkers,
                activeByHandler, now);
        int slots = Math.min(request.maxShards(), node.capacity() - load.workerTotalActive(node.workerId()));
        if (slots <= 0) {
            return List.of();
        }
        PollingWorker pollingWorker = new PollingWorker(node.workerId(), slots, node.handlers());
        Map<CandidateShard, Candidate> indexed = new HashMap<>();
        List<CandidateShard> choices = new ArrayList<>(candidates.size());
        for (Candidate candidate : candidates) {
            ShardTask task = candidate.task();
            boolean stealable = !now.isBefore(task.availableAt().plus(settings.workStealingGrace()));
            CandidateShard choice = new CandidateShard(task.runId(), task.shard().index(),
                    candidate.definition().handlerName(), task.shard().total(), task.targetWorkerId(), stealable);
            indexed.put(choice, candidate);
            choices.add(choice);
        }
        List<CandidateShard> selected = allocation.allocate(pollingWorker, choices, load);
        if (selected.isEmpty()) {
            return List.of();
        }
        List<Candidate> picked = selected.stream()
                .filter(choice -> indexed.containsKey(choice) && choice.matchesWorker(pollingWorker))
                .distinct()
                .limit(slots)
                .map(indexed::get)
                .sorted(Comparator.comparing((Candidate row) -> row.task().runId())
                        .thenComparingInt(row -> row.task().shard().index()))
                .toList();
        if (picked.isEmpty()) {
            return List.of();
        }
        return grant(node.workerId(), now, picked);
    }

    private List<ShardExecutionTask> grant(String workerId, Instant now, List<Candidate> picked) {
        List<ShardTask> claimed = picked.stream().map(candidate -> candidate.task().claim(workerId, now,
                settings.leaseDuration(), candidate.definition().executionTimeout())).toList();
        int[] rows = store.shards().claim(claimed);
        List<TaskAttempt> attempts = new ArrayList<>();
        List<ShardExecutionTask> granted = new ArrayList<>();
        for (int i = 0; i < rows.length; i++) {
            if (rows[i] == Statement.SUCCESS_NO_INFO) {
                throw new IllegalStateException("驱动未返回逐行领取结果，无法安全发放租约");
            }
            if (rows[i] != 1) {
                continue;
            }
            ShardTask task = claimed.get(i);
            Candidate candidate = picked.get(i);
            TaskAttempt attempt = TaskAttempt.start(task.attemptId(), workerId, now);
            attempts.add(attempt);
            granted.add(new ShardExecutionTask(task.attemptId(), candidate.definition().jobCode(),
                    candidate.definition().handlerName(), candidate.scheduledAt(), task.shard(),
                    candidate.definition().parameters(), attempt.traceId()));
        }
        store.attempts().insertAll(attempts);
        return granted;
    }

    /**
     * 锁定节点与在途租约后核对代次，旧批次仅返回指令，不续租、不追加日志、不收回孤儿。
     *
     * @param request 当前注册会话的心跳序号、完整在途尝试标识集合及增量日志
     * @return 按尝试标识绑定的控制指令回执
     * @throws WindProtocolException 进程未注册或已被清理
     */
    public WorkerHeartbeatResponse heartbeat(WorkerHeartbeatRequest request) {
        return store.tx().execute(tx -> {
            long previous = store.workers().lockHeartbeatSequence(request.namespace(), request.appCode(), request.workerId())
                    .orElseThrow(WindProtocolException::workerUnregistered);
            List<ShardTask> held = store.shards().lockHeld(request.namespace(), request.appCode(), request.workerId());
            Map<String, Instant> cancellations = store.runs().cancellations(held.stream()
                    .map(ShardTask::runId).distinct().toList());
            Instant now = clock.now();
            Map<ShardAttemptId, AttemptDirective> directives = new HashMap<>();
            for (ShardTask task : held) {
                directives.put(task.attemptId(), task.evaluateDirective(now, cancellations.get(task.runId())));
            }
            if (request.sequence() >= previous) {
                store.workers().heartbeat(request.namespace(), request.appCode(), request.workerId(), request.sequence(), now);
                reconcile(request, held, cancellations, directives, now);
            }
            List<ShardAttemptDirective> results = request.running().stream()
                    .map(attemptId -> new ShardAttemptDirective(attemptId,
                            directives.getOrDefault(attemptId, AttemptDirective.FENCED)))
                    .toList();
            return new WorkerHeartbeatResponse(results);
        });
    }

    /**
     * 超过宽限期且从未确认的遗漏租约，若回收器尚未结算，仍按未送达收回。取消中的分片不能重新发放。
     *
     * @param request       已通过序号校验的心跳
     * @param held          本事务锁定的租约
     * @param cancellations 运行的首次取消时刻
     * @param directives    所持代次在裁决时刻的指令
     * @param now           本批共用的裁决时刻
     */
    private void reconcile(WorkerHeartbeatRequest request, List<ShardTask> held, Map<String, Instant> cancellations,
                           Map<ShardAttemptId, AttemptDirective> directives, Instant now) {
        Set<ShardAttemptId> reported = Set.copyOf(request.running());
        Map<ShardTask, Instant> expiries = new HashMap<>();
        Instant renewedUntil = now.plus(settings.leaseDuration());
        List<ShardTask> orphans = new ArrayList<>();
        Instant cutoff = now.minus(settings.unconfirmedClaimGrace());
        for (ShardTask task : held) {
            ShardAttemptId attemptId = task.attemptId();
            if (!reported.contains(attemptId)) {
                if (!cancellations.containsKey(task.runId()) && task.isUnconfirmedBefore(cutoff)) {
                    orphans.add(task);
                }
                continue;
            }
            if (directives.get(attemptId) == AttemptDirective.CONTINUE) {
                expiries.put(task, renewedUntil);
            } else if (!task.confirmed() && task.leaseExpireAt() != null) {
                // 首次上报即使已到期也证明领取送达。只确认送达，不延长租约。
                expiries.put(task, task.leaseExpireAt());
            }
        }
        store.shards().confirm(expiries);
        if (!orphans.isEmpty()) {
            store.shards().reclaimUnconfirmed(orphans);
            int[] updated = store.attempts().finishUndelivered(orphans, now);
            List<ShardAttemptId> lostAttempts = new ArrayList<>(orphans.size());
            for (int i = 0; i < updated.length; i++) {
                if (updated[i] == 1 || updated[i] == Statement.SUCCESS_NO_INFO) {
                    lostAttempts.add(orphans.get(i).attemptId());
                }
            }
            List<JobAlertEvent> events = alerts.isEnabled() && !lostAttempts.isEmpty()
                    ? store.attempts().findAlertSummaries(lostAttempts).stream()
                            .map(summary -> JobAlertEvent.attemptLost(summary.namespace(), summary.appCode(),
                                    summary.jobCode(), summary.runId(), summary.triggerType(), summary.shardIndex(),
                                    summary.attemptEpoch(), summary.workerId(), summary.traceId(),
                                    AttemptRepository.UNDELIVERED_REASON, now))
                            .toList()
                    : List.of();
            int lostCount = lostAttempts.size();
            JobRunCoordinator.afterCommit(() -> {
                metrics.recordAttemptsCompleted(AttemptStatus.LOST, lostCount);
                events.forEach(alerts::publish);
                broker.notifyAppReady(request.namespace(), request.appCode());
            });
        }
        Map<ShardAttemptId, List<String>> logs = new HashMap<>();
        for (AttemptLogBatch batch : request.logs()) {
            if (!reported.contains(batch.attemptId()) || batch.lines().isEmpty()) {
                continue;
            }
            if (directives.getOrDefault(batch.attemptId(), AttemptDirective.FENCED) != AttemptDirective.FENCED) {
                logs.computeIfAbsent(batch.attemptId(), key -> new ArrayList<>()).addAll(batch.lines());
            }
        }
        store.attempts().appendLogs(logs);
    }

    /**
     * 结算仍匹配命名空间、应用、持有者和代次的租约。主动停机同时移除节点，阻止尚未返回的长轮询重新领取。
     *
     * @param request 结果与最后一批日志
     * @return 当前代次首次结算成功返回 true，重复或已被回收的代次不写入并返回 false
     */
    public boolean complete(WorkerCompleteRequest request) {
        return Boolean.TRUE.equals(store.tx().execute(tx -> {
            boolean shutdown = request.status() == AttemptStatus.WORKER_SHUTDOWN;
            if (shutdown) {
                store.workers().lock(request.namespace(), request.appCode(), request.workerId());
            }
            return runs.settle(request.namespace(), request.appCode(), request.workerId(), request.attemptId(),
                    request.status(), request.retryable(), request.errorMessage(), request.logs());
        }));
    }
}
