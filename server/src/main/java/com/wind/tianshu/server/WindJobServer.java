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
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.spi.SchedulerClient;
import com.wind.tianshu.spi.SchedulerStore;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ExecutionAssignment;
import com.wind.tianshu.spi.model.LeaseRenewal;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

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

    private @Nullable ScheduledExecutorService reconciliationExecutor;

    private volatile boolean reconciliationStopped;

    public WindJobServer(SchedulerStore store, Clock clock, Duration leaseDuration) {
        if (leaseDuration.isZero() || leaseDuration.isNegative()) {
            throw new IllegalArgumentException("租约时长必须为正数");
        }
        this.store = store;
        this.clock = clock;
        this.leaseDuration = leaseDuration;
    }

    @Override
    public void declareHandler(String application, String handlerKey, HandlerCapability capability) {
        store.declareHandler(application, handlerKey, capability);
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
    public @Nullable JobDefinition findJob(JobKey jobKey) {
        return store.findJob(jobKey);
    }

    @Override
    public @Nullable JobRun findRun(String runId) {
        return store.findRun(runId);
    }

    @Override
    public List<JobRun> queryRuns(JobKey jobKey, @Nullable String afterRunId, int limit) {
        return store.queryRuns(jobKey, afterRunId, limit);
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
        executor.scheduleWithFixedDelay(() -> {
            try {
                String cursor = null;
                do {
                    cursor = reconcileOpenRuns(cursor, pageSize);
                } while (cursor != null && !reconciliationStopped);
            } catch (RuntimeException failure) {
                LOGGER.log(System.Logger.Level.WARNING, "恢复扫描失败，将在下一轮重试");
            }
        }, 0, intervalNanos, TimeUnit.NANOSECONDS);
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
     *
     * @param afterRunId 上一页最后的运行标识，首屏为 null
     * @param pageSize 正数分页大小
     * @return 本页最后的运行标识；无数据时为 null
     */
    public @Nullable String reconcileOpenRuns(@Nullable String afterRunId, int pageSize) {
        if (pageSize < 1) {
            throw new IllegalArgumentException("分页大小必须为正数");
        }
        List<JobRun> runs = store.queryOpenRuns(afterRunId, pageSize);
        for (JobRun run : runs) {
            reconcileRun(run, pageSize);
        }
        return runs.isEmpty() ? null : runs.getLast().runId();
    }

    private void reconcileRun(JobRun run, int pageSize) {
        String afterWorkItemId = null;
        while (true) {
            List<JobWorkItem> works = store.queryWorkItems(run.runId(), afterWorkItemId, pageSize);
            if (works.isEmpty()) {
                break;
            }
            for (JobWorkItem work : works) {
                if (work.state() == JobWorkItemState.CLAIMED && work.currentAttemptId() != null) {
                    ExecutionAttempt attempt = store.findAttempt(work.currentAttemptId());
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
        JobRun current = store.findRun(run.runId());
        if (current != null) {
            store.closeRun(current.runId(), current.version());
        }
    }

}
