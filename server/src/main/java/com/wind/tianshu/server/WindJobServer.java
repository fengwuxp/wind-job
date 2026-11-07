package com.wind.tianshu.server;

import com.wind.tianshu.WindJobScheduler;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobRunRerun;
import com.wind.tianshu.model.query.JobRunQuery;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.WorkItemResolution;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.WorkerStatus;
import com.wind.tianshu.model.WorkerObservation;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.JobConfigurationChange;
import com.wind.tianshu.model.JobStateChange;
import com.wind.tianshu.model.JobRunCancellation;
import com.wind.tianshu.model.request.ChangeJobStateRequest;
import com.wind.tianshu.model.request.CancelJobRunRequest;
import com.wind.tianshu.model.request.UpdateJobRequest;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.model.request.RerunJobRequest;
import com.wind.tianshu.spi.SchedulerClient;
import com.wind.tianshu.spi.SchedulerStore;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ExecutionAssignment;
import com.wind.tianshu.spi.model.LeaseRenewal;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import com.wind.tianshu.server.ScanObservation.Failure;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

/**
 * 调度服务用例。身份认证、通信和存储装配由外围负责。
 *
 * @author wuxp
 * @since 2026-10-29
 */
@NullMarked
public final class WindJobServer implements WindJobScheduler, SchedulerClient {

    private static final System.Logger LOGGER = System.getLogger(WindJobServer.class.getName());

    private final SchedulerStore store;

    private final Clock clock;

    private final Duration leaseDuration;

    private final BiConsumer<ScanObservation, Throwable> scanFailureObserver;

    private volatile ScanObservation schedulingObservation = new ScanObservation(ScanObservation.Kind.SCHEDULING,
            ScanObservation.State.NOT_STARTED, null, null, null, 0, 0, null);

    private volatile ScanObservation reconciliationObservation = new ScanObservation(ScanObservation.Kind.RECONCILIATION,
            ScanObservation.State.NOT_STARTED, null, null, null, 0, 0, null);

    private @Nullable ScheduledExecutorService reconciliationExecutor;

    private volatile boolean reconciliationStopped;

    private @Nullable ScheduledExecutorService schedulingExecutor;

    private volatile boolean schedulingStopped;

    public WindJobServer(SchedulerStore store, Clock clock, Duration leaseDuration) {
        this(store, clock, leaseDuration, WindJobServer::logScanFailure);
    }

    /**
     * @param store 原子持久状态能力
     * @param clock 本实例观察时钟，不替代存储授权的权威时间
     * @param leaseDuration 正数租约时长
     * @param scanFailureObserver 后台扫描失败的本地原始原因诊断出口；两种扫描可并发同步回调，必须快速有界。
     *                            宿主负责脱敏与保存，回调 RuntimeException 不改变扫描结果
     */
    public WindJobServer(SchedulerStore store, Clock clock, Duration leaseDuration,
                         BiConsumer<ScanObservation, Throwable> scanFailureObserver) {
        if (leaseDuration.isZero() || leaseDuration.isNegative()) {
            throw new IllegalArgumentException("租约时长必须为正数");
        }
        this.store = store;
        this.clock = clock;
        this.leaseDuration = leaseDuration;
        this.scanFailureObserver = scanFailureObserver;
    }

    /**
     * 只读本实例两类后台扫描观察，不读取存储、不推进扫描或计算健康阈值。
     * @return 固定 scheduling/reconciliation 两项不可变快照，各项独立采样，重启后重新开始
     */
    public Map<String, ScanObservation> queryScanObservations() {
        return Map.of("scheduling", schedulingObservation, "reconciliation", reconciliationObservation);
    }

    private static void logScanFailure(ScanObservation observation, Throwable failure) {
        LOGGER.log(System.Logger.Level.WARNING, "扫描未完成，kind=" + observation.kind() + "，failure=" + observation.failure());
    }

    @Override
    public void declareHandler(String application, String handlerKey, HandlerCapability capability) {
        store.declareHandler(application, handlerKey, capability);
    }

    @Override
    public void reportWorkerStatus(WorkerStatus status) {
        store.reportWorkerStatus(status);
    }

    @Override
    public List<WorkerObservation> queryWorkers(String application, @Nullable String afterWorkerId, int limit) {
        return store.queryWorkers(application, afterWorkerId, limit);
    }

    @Override
    public JobDefinition createJob(JobKey key, JobSpec spec, JobDefinitionState initialState) {
        return store.createJob(key, spec, initialState);
    }

    @Override
    public JobDefinition updateJob(UpdateJobRequest request) {
        return store.updateJob(request);
    }

    @Override
    public List<JobDefinition> queryJobs(String application, @Nullable String afterName, int limit) {
        return store.queryJobs(application, afterName, limit);
    }

    @Override
    public List<JobConfigurationChange> queryJobChanges(JobKey key, long afterVersion, int limit) {
        return store.queryJobChanges(key, afterVersion, limit);
    }

    @Override
    public JobDefinition changeJobState(ChangeJobStateRequest request) {
        return store.changeJobState(request);
    }

    @Override
    public List<JobStateChange> queryJobStateChanges(JobKey key, long afterSequence, int limit) {
        return store.queryJobStateChanges(key, afterSequence, limit);
    }

    @Override
    public JobRun cancelRun(CancelJobRunRequest request) {
        return store.requestCancellation(request);
    }

    @Override
    public List<JobRunCancellation> queryRunCancellations(String runId, long afterSequence, int limit) {
        return store.queryRunCancellations(runId, afterSequence, limit);
    }

    @Override
    public JobDefinition createJob(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy, JobDefinitionState initialState) {
        return createJob(key, handlerKey, parameters, executionPolicy, initialState, new Sharding(1, Map.of()));
    }

    @Override
    public JobDefinition createJob(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy,
                                   JobDefinitionState initialState, Sharding sharding) {
        return store.createJob(key, handlerKey, parameters, executionPolicy, initialState, sharding);
    }

    @Override
    public JobRun triggerJob(JobKey jobKey, String requestId, @Nullable String parameters) {
        JobDefinition definition = store.findJob(jobKey);
        if (definition == null) {
            throw new SchedulerException(SchedulerError.NOT_FOUND, "任务不存在");
        }
        if (definition.sharding() == null) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "旧工作定义不能作为固定分片运行");
        }
        return store.acceptShardRun(jobKey, definition.version(), requestId, clock.instant(), parameters);
    }

    @Override
    public JobRun rerun(RerunJobRequest request) {
        return store.acceptRerun(request);
    }

    @Override
    public @Nullable JobRunRerun findRunRerun(String runId) {
        return store.findRunRerun(runId);
    }

    @Override
    public JobDefinition pauseJob(JobKey jobKey, long expectedVersion) {
        return store.changeJobState(jobKey, expectedVersion, JobDefinitionState.PAUSED);
    }

    @Override
    public JobDefinition resumeJob(JobKey jobKey, long expectedVersion) {
        return store.changeJobState(jobKey, expectedVersion, JobDefinitionState.ENABLED);
    }

    @Override
    public JobDefinition retireJob(JobKey jobKey, long expectedVersion) {
        return store.changeJobState(jobKey, expectedVersion, JobDefinitionState.RETIRED);
    }

    @Override
    public JobRun cancelRun(String runId) {
        return store.requestCancellation(runId);
    }

    @Override
    public JobWorkItem resolveWorkItem(ResolveWorkItemRequest request) {
        return store.resolveWorkItem(request);
    }

    @Override
    public List<WorkItemResolution> queryWorkItemResolutions(String workItemId, long afterVersion, int limit) {
        return store.queryWorkItemResolutions(workItemId, afterVersion, limit);
    }

    @Override
    public @Nullable JobDefinition findJob(JobKey jobKey) {
        return store.findJob(jobKey);
    }

    @Override
    public @Nullable JobRun findRun(String runId) {
        return store.findRun(runId);
    }

    @Override
    public @Nullable JobWorkItem findWorkItem(String workItemId) {
        return store.findWorkItem(workItemId);
    }

    @Override
    public List<JobRun> queryRuns(JobKey jobKey, @Nullable String afterRunId, int limit) {
        return store.queryRuns(jobKey, afterRunId, limit);
    }

    @Override
    public List<JobRun> queryRecentRuns(JobRunQuery query) {
        return store.queryRecentRuns(query);
    }

    @Override
    public List<JobWorkItem> queryWorkItems(String runId, @Nullable String afterWorkItemId, int limit) {
        return store.queryWorkItems(runId, afterWorkItemId, limit);
    }

    @Override
    public List<ExecutionAttempt> queryAttempts(String workItemId, int afterAttemptNumber, int limit) {
        return store.queryAttempts(workItemId, afterAttemptNumber, limit);
    }

    @Override
    public List<ExecutionAssignment> claim(ClaimWorkRequest request) {
        return store.claim(request, leaseDuration);
    }

    @Override
    public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
        return store.claimShards(request, leaseDuration);
    }

    @Override
    public LeaseRenewal startAttempt(String attemptId, String workerId, String startRequestId) {
        return store.startAttempt(attemptId, workerId, startRequestId);
    }

    @Override
    public void releaseNotStarted(String attemptId, String workerId, String releaseRequestId, String reason) {
        store.releaseNotStarted(attemptId, workerId, releaseRequestId, reason);
    }

    @Override
    public LeaseRenewal renew(String attemptId, String workerId) {
        return store.renew(attemptId, workerId, leaseDuration);
    }

    @Override
    public void report(ReportExecutionRequest request) {
        store.reportAttempt(request);
        ExecutionAttempt attempt = store.findAttempt(request.attemptId());
        if (attempt == null) {
            throw new SchedulerException(SchedulerError.NOT_FOUND, "执行尝试不存在");
        }
        JobWorkItem work = store.findWorkItem(attempt.workItemId());
        if (work == null) {
            throw new SchedulerException(SchedulerError.NOT_FOUND, "执行工作不存在");
        }
        JobRun run = store.findRun(work.runId());
        if (run == null) {
            throw new SchedulerException(SchedulerError.NOT_FOUND, "运行不存在");
        }
        store.closeRun(run.runId(), run.version());
    }

    /** 启动周期计划驱动；与恢复驱动分别管理，不创建独立调度模块或本地主节点。 */
    public synchronized void startScheduling(Duration interval, int pageSize) {
        if (interval.isNegative() || interval.isZero() || pageSize < 1) {
            throw new IllegalArgumentException("计划扫描间隔和分页大小必须为正数");
        }
        if (schedulingStopped || schedulingExecutor != null) {
            throw new IllegalStateException("计划扫描已启动或关闭");
        }
        long intervalNanos = interval.toNanos();
        schedulingExecutor = Executors.newSingleThreadScheduledExecutor();
        schedulingExecutor.scheduleWithFixedDelay(() -> scanRound(ScanObservation.Kind.SCHEDULING, pageSize),
                0, intervalNanos, TimeUnit.NANOSECONDS);
    }

    /** 停止后续计划推进，等待已进入的原子受理完成；不暂停持久定义或取消已有运行。 */
    public synchronized void shutdownScheduling() {
        schedulingStopped = true;
        if (schedulingExecutor != null) {
            schedulingExecutor.shutdown();
        }
    }

    /** 等待当前计划驱动退出；超时返回 false，不证明在途存储调用已经结束。 */
    public boolean awaitSchedulingTermination(Duration timeout) throws InterruptedException {
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("等待时间不能为负数");
        }
        ScheduledExecutorService executor;
        synchronized (this) {
            executor = schedulingExecutor;
        }
        return executor == null || executor.awaitTermination(timeout.toNanos(), TimeUnit.NANOSECONDS);
    }

    /**
     * 按应用/任务名全序推进一页到期或待补偿计划。时间和再次资格检查均在 Store 内完成。
     * 已定位任务的版本或配置拒绝记录后继续；不可用或未分类错误抛出，不把失败当空结果。
     *
     * @param afterKey 上一页最后任务身份，null 表示新一轮
     * @param pageSize 正数页大小
     * @return 排他的继续扫描游标；当前无数据或驱动已关闭时为 null
     */
    public @Nullable JobKey scanScheduledJobs(@Nullable JobKey afterKey, int pageSize) {
        return scanScheduledJobs(afterKey, pageSize, null);
    }

    private @Nullable JobKey scanScheduledJobs(@Nullable JobKey afterKey, int pageSize, @Nullable ScanRound round) {
        if (pageSize < 1) {
            throw new IllegalArgumentException("计划扫描分页必须为正数");
        }
        if (schedulingStopped) {
            return null;
        }
        if (round != null) {
            round.clearTarget();
        }
        List<JobDefinition> definitions = store.queryDueJobs(afterKey, pageSize);
        for (JobDefinition definition : definitions) {
            if (schedulingStopped) {
                return null;
            }
            if (round != null) {
                round.examine(definition.key(), null);
            }
            try {
                store.acceptScheduledRun(definition.key(), definition.version());
            } catch (SchedulerException failure) {
                boolean configurationRejected = failure.getError() == SchedulerError.STATE_CONFLICT
                        || failure.getError() == SchedulerError.REQUEST_CONFLICT;
                if (!configurationRejected) {
                    throw failure;
                }
                if (round == null) {
                    LOGGER.log(System.Logger.Level.WARNING, "计划未受理，需复核任务配置或前提，jobKey=" + definition.key()
                            + "，error=" + failure.getError());
                } else {
                    round.reject(failure);
                }
            }
        }
        return definitions.isEmpty() ? null : definitions.getLast().key();
    }

    /** 启动后台恢复扫描；实例关闭后不可再次启动。 */
    public synchronized void startReconciliation(Duration interval, int pageSize) {
        if (interval.isNegative() || interval.isZero() || pageSize < 1) {
            throw new IllegalArgumentException("恢复扫描间隔和分页大小必须为正数");
        }
        if (reconciliationStopped || reconciliationExecutor != null) {
            throw new IllegalStateException("恢复扫描已启动或关闭");
        }
        long intervalNanos = interval.toNanos();
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        reconciliationExecutor = executor;
        executor.scheduleWithFixedDelay(() -> scanRound(ScanObservation.Kind.RECONCILIATION, pageSize),
                0, intervalNanos, TimeUnit.NANOSECONDS);
    }

    /** 停止后续扫描；当前存储调用不被强制中断。 */
    public synchronized void shutdownReconciliation() {
        reconciliationStopped = true;
        if (reconciliationExecutor != null) {
            reconciliationExecutor.shutdown();
        }
    }

    /** 等待恢复线程退出，超时返回 false。 */
    public boolean awaitReconciliationTermination(Duration timeout) throws InterruptedException {
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("等待时间不能为负数");
        }
        ScheduledExecutorService executor;
        synchronized (this) {
            executor = reconciliationExecutor;
        }
        return executor == null || executor.awaitTermination(timeout.toNanos(), TimeUnit.NANOSECONDS);
    }

    /**
     * 处理一页开放运行并返回继续扫描的游标；返回 null 表示当前扫描已结束。
     * 定期重新从 null 开始扫描，以补偿提交后退出和并发变化。
     * 已定位运行的领域错误记录诊断后继续下一运行；存储不可用、权限和未知实现错误向外传播。
     * 停止后返回 null，不再开始新存储操作；已经进入的存储调用不会被强制中断。
     *
     * @param afterRunId 上一页最后的运行标识，首屏为 null
     * @param pageSize 正数分页大小
     * @return 本页最后的运行标识；无数据时为 null
     */
    public @Nullable String reconcileOpenRuns(@Nullable String afterRunId, int pageSize) {
        return reconcileOpenRuns(afterRunId, pageSize, null);
    }

    private @Nullable String reconcileOpenRuns(@Nullable String afterRunId, int pageSize, @Nullable ScanRound round) {
        if (pageSize < 1) {
            throw new IllegalArgumentException("分页大小必须为正数");
        }
        if (reconciliationStopped) {
            return null;
        }
        if (round != null) {
            round.clearTarget();
        }
        List<JobRun> runs = store.queryOpenRuns(afterRunId, pageSize);
        for (JobRun run : runs) {
            if (reconciliationStopped) {
                return null;
            }
            if (round != null) {
                round.examine(run.jobKey(), run.runId());
            }
            try {
                reconcileRun(run, pageSize);
            } catch (SchedulerException failure) {
                if (!isolatedRunFailure(failure.getError())) {
                    throw failure;
                }
                if (round == null) {
                    LOGGER.log(System.Logger.Level.WARNING, "运行恢复未完成，继续后续运行，runId=" + run.runId() + "，原因=" + failure.getError());
                } else {
                    round.reject(failure);
                }
            }
        }
        return runs.isEmpty() ? null : runs.getLast().runId();
    }

    private void scanRound(ScanObservation.Kind kind, int pageSize) {
        ScanRound round = new ScanRound(kind);
        round.publish(ScanObservation.State.RUNNING, null);
        try {
            if (kind == ScanObservation.Kind.SCHEDULING) {
                JobKey cursor = null;
                do {
                    cursor = scanScheduledJobs(cursor, pageSize, round);
                } while (cursor != null && !schedulingStopped);
            } else {
                String cursor = null;
                do {
                    cursor = reconcileOpenRuns(cursor, pageSize, round);
                } while (cursor != null && !reconciliationStopped);
            }
            boolean stopped = kind == ScanObservation.Kind.SCHEDULING ? schedulingStopped : reconciliationStopped;
            ScanObservation.State state;
            if (stopped) {
                state = ScanObservation.State.INTERRUPTED;
            } else if (round.rejected > 0) {
                state = ScanObservation.State.PARTIAL;
            } else {
                state = ScanObservation.State.SUCCEEDED;
            }
            round.publish(state, clock.instant());
        } catch (RuntimeException failure) {
            round.fail(failure);
        } catch (Error failure) {
            try {
                round.fail(failure);
            } finally {
                // Error 仍由调度执行器终止该后台任务，不能因增加观察而悄悄吞掉。
                throw failure;
            }
        }
    }

    private void observeScanFailure(ScanObservation observation, Throwable failure) {
        try {
            scanFailureObserver.accept(observation, failure);
        } catch (RuntimeException observerFailure) {
            LOGGER.log(System.Logger.Level.WARNING, "扫描诊断回调失败，原扫描结果保持，kind=" + observation.kind()
                    + "，errorType=" + observerFailure.getClass().getName());
        }
    }

    /** 每个后台轮次独占的累加器；显式传递到私有分页入口，公共单页调用不冒充完整轮次。 */
    private final class ScanRound {
        private final ScanObservation.Kind kind;
        private final Instant startedAt;
        private final @Nullable Instant lastSucceededAt;
        private long examined;
        private long rejected;
        private @Nullable JobKey jobKey;
        private @Nullable String runId;
        private @Nullable Failure failure;

        private ScanRound(ScanObservation.Kind kind) {
            this.kind = kind;
            startedAt = clock.instant();
            ScanObservation previous = kind == ScanObservation.Kind.SCHEDULING ? schedulingObservation : reconciliationObservation;
            lastSucceededAt = previous.lastSucceededAt();
        }

        private void clearTarget() {
            jobKey = null;
            runId = null;
        }

        private void examine(JobKey jobKey, @Nullable String runId) {
            this.jobKey = jobKey;
            this.runId = runId;
            examined++;
            publish(ScanObservation.State.RUNNING, null);
        }

        private void reject(RuntimeException cause) {
            rejected++;
            failure = failure(cause);
            observeScanFailure(publish(ScanObservation.State.RUNNING, null), cause);
        }

        private void fail(Throwable cause) {
            failure = failure(cause);
            // 处理阶段失败先发布；同步诊断回调和线程退出仍可能在途，须另行 awaitTermination。
            observeScanFailure(publish(ScanObservation.State.FAILED, clock.instant()), cause);
        }

        private Failure failure(Throwable cause) {
            String code = "UNEXPECTED";
            if (cause instanceof SchedulerException schedulerFailure) {
                code = schedulerFailure.getError().name();
            }
            return new Failure(code, cause.getClass().getName(), jobKey, runId);
        }

        private ScanObservation publish(ScanObservation.State state, @Nullable Instant finishedAt) {
            @Nullable Instant succeededAt = lastSucceededAt;
            if (state == ScanObservation.State.SUCCEEDED) {
                succeededAt = finishedAt;
            }
            ScanObservation observation = new ScanObservation(kind, state, startedAt, finishedAt, succeededAt, examined, rejected, failure);
            if (kind == ScanObservation.Kind.SCHEDULING) {
                schedulingObservation = observation;
            } else {
                reconciliationObservation = observation;
            }
            return observation;
        }
    }

    private static boolean isolatedRunFailure(SchedulerError error) {
        return error == SchedulerError.NOT_FOUND || error == SchedulerError.STATE_CONFLICT
                || error == SchedulerError.REQUEST_CONFLICT || error == SchedulerError.EXECUTION_EXPIRED;
    }

    private void reconcileRun(JobRun run, int pageSize) {
        String afterWorkItemId = null;
        while (!reconciliationStopped) {
            List<JobWorkItem> works = store.queryWorkItems(run.runId(), afterWorkItemId, pageSize);
            if (works.isEmpty()) {
                break;
            }
            for (JobWorkItem work : works) {
                if (reconciliationStopped) {
                    return;
                }
                if (work.state() == JobWorkItemState.CLAIMED && work.currentAttemptId() != null) {
                    ExecutionAttempt attempt = store.findAttempt(work.currentAttemptId());
                    if (reconciliationStopped) {
                        return;
                    }
                    if (attempt == null) {
                        throw new SchedulerException(SchedulerError.NOT_FOUND, "当前执行尝试不存在");
                    }
                    store.expireAttempt(attempt.attemptId(), attempt.workerId());
                } else if (work.state() == JobWorkItemState.READY) {
                    store.stopWorkItem(work.workItemId());
                }
            }
            afterWorkItemId = works.getLast().workItemId();
        }
        if (reconciliationStopped) {
            return;
        }
        JobRun current = store.findRun(run.runId());
        if (current != null && !reconciliationStopped) {
            store.closeRun(current.runId(), current.version());
        }
    }

}
