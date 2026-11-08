package com.wind.tianshu.client;

import com.wind.tianshu.WindJobExecution;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.WorkerPhase;
import com.wind.tianshu.exception.JobStoppedException;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.exception.WindJobFailureException;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobContext;
import com.wind.tianshu.model.WorkerStatus;
import com.wind.tianshu.spi.SchedulerClient;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.LeaseRenewal;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

/**
 * 常驻应用内的分片执行器。调用端必须为通信实现配置有限超时，并支持中断以释放在途通信资源。
 * 回报等待受尝试固定期限和关闭宽限约束；调用忽略中断时结束本地等待，但不伪称整个执行器已退出。
 *
 * @author wuxp
 * @since 2026-10-29
 */
@NullMarked
public final class WindJobWorker {

    private static final System.Logger LOGGER = System.getLogger(WindJobWorker.class.getName());

    private static final long CLAIM_COOLDOWN_UNIT = TimeUnit.SECONDS.toNanos(1);

    private static final long MAX_CLAIM_COOLDOWN = TimeUnit.SECONDS.toNanos(30);

    private static final long RELEASE_RETRY_WINDOW = TimeUnit.SECONDS.toNanos(1);

    private final SchedulerClient scheduler;
    private final String application;
    private final String workerId;
    private final Map<String, HandlerBinding<?>> bindings;
    private final Map<String, HandlerCapability> capabilities;
    private final BiConsumer<JobContext, Throwable> failureObserver;

    private final @Nullable WindJobLogs logs;
    private final Semaphore slots;
    private final int capacity;
    private final long pollNanos;
    private final long maxEmptyPollDelay;
    private volatile long nextEmptyPollAt;
    private long emptyPollDelay;
    private final long renewNanos;
    private final long marginNanos;
    private final ExecutorService executionPool;
    private final ExecutorService reportingPool;
    private final ScheduledExecutorService controlPool;
    private final ScheduledExecutorService observationPool;
    private final long statusIntervalNanos;
    private final AtomicInteger stoppedExecutionPools = new AtomicInteger();
    private final AtomicBoolean statusQueued = new AtomicBoolean();
    private final AtomicBoolean statusFinished = new AtomicBoolean();
    private volatile boolean observing;
    private final ConcurrentHashMap<String, Long> seen = new ConcurrentHashMap<>();
    private final java.util.Set<String> activeAttempts = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closing = new AtomicBoolean();
    private final AtomicBoolean claimingStopped = new AtomicBoolean();
    private final Map<String, ClaimBackoff> claimBackoffs = new HashMap<>();
    private final AtomicBoolean polling = new AtomicBoolean();
    private final AtomicBoolean refillRequested = new AtomicBoolean();
    private final CountDownLatch shutdownSignal = new CountDownLatch(1);
    private final CountDownLatch terminated = new CountDownLatch(1);
    private final Object lock = new Object();
    private @Nullable ClaimWorkRequest pending;
    private int active;
    private volatile long shutdownDeadline;
    private @Nullable ScheduledFuture<?> pollingTask;
    private @Nullable ScheduledFuture<?> statusTask;
    private long statusSequence;

    /** 使用独立的十秒观察周期；该周期不改变执行租约或任务轮询间隔。 */
    public WindJobWorker(SchedulerClient scheduler, String application, String workerId, List<HandlerBinding<?>> handlers,
                         int capacity, Duration pollInterval, Duration renewInterval, Duration safetyMargin) {
        this(scheduler, application, workerId, handlers, capacity, pollInterval, renewInterval, safetyMargin, Duration.ofSeconds(10));
    }

    /**
     * @param statusInterval 实例观察周期，须为正数；完整绑定声明成功后启动，失败不影响业务结果
     */
    public WindJobWorker(SchedulerClient scheduler, String application, String workerId, List<HandlerBinding<?>> handlers,
                         int capacity, Duration pollInterval, Duration renewInterval, Duration safetyMargin, Duration statusInterval) {
        this(scheduler, application, workerId, handlers, capacity, pollInterval, renewInterval, safetyMargin, statusInterval,
                WindJobWorker::logFailure);
    }

    /** 使用原有受控摘要诊断，并可选采集执行日志；日志资源由宿主独立关闭。 */
    public WindJobWorker(SchedulerClient scheduler, String application, String workerId, List<HandlerBinding<?>> handlers,
                         int capacity, Duration pollInterval, Duration renewInterval, Duration safetyMargin, Duration statusInterval,
                         @Nullable WindJobLogs logs) {
        this(scheduler, application, workerId, handlers, capacity, pollInterval, renewInterval, safetyMargin, statusInterval,
                WindJobWorker::logFailure, logs);
    }

    /**
     * 为业务和输入转换失败提供本地诊断出口；旧构造器仅记录执行关联及错误类型，不输出异常原文。
     * 回调在执行线程同步调用，必须快速且有界；不得以阻塞远端日志服务延长任务执行。
     *
     * @param statusInterval 实例观察周期，须为正数
     * @param failureObserver 接收执行身份与原始异常，可能并发调用；宿主负责脱敏、访问和保留策略。
     *                        回调的 RuntimeException 会被隔离，不改变业务结果或阻止回报
     */
    public WindJobWorker(SchedulerClient scheduler, String application, String workerId, List<HandlerBinding<?>> handlers,
                         int capacity, Duration pollInterval, Duration renewInterval, Duration safetyMargin, Duration statusInterval,
                         BiConsumer<JobContext, Throwable> failureObserver) {
        this(scheduler, application, workerId, handlers, capacity, pollInterval, renewInterval, safetyMargin, statusInterval,
                failureObserver, null);
    }

    /**
     * @param logs 可选的执行日志采集器；日志的关闭和上传由宿主独立管理，不参与业务回报
     */
    public WindJobWorker(SchedulerClient scheduler, String application, String workerId, List<HandlerBinding<?>> handlers,
                         int capacity, Duration pollInterval, Duration renewInterval, Duration safetyMargin, Duration statusInterval,
                         BiConsumer<JobContext, Throwable> failureObserver, @Nullable WindJobLogs logs) {
        if (application.isBlank() || workerId.isBlank() || capacity < 1 || handlers.isEmpty()
                || pollInterval.isNegative() || pollInterval.isZero() || renewInterval.isNegative() || renewInterval.isZero()
                || safetyMargin.isNegative()) {
            throw new IllegalArgumentException("应用、实例、处理器、容量和时间配置不合法");
        }
        this.scheduler = scheduler;
        this.application = application;
        this.workerId = workerId;
        this.failureObserver = Objects.requireNonNull(failureObserver, "本地诊断回调不能为空");
        this.logs = logs;
        Map<String, HandlerBinding<?>> local = new HashMap<>();
        Map<String, HandlerCapability> declared = new HashMap<>();
        for (HandlerBinding<?> handler : handlers) {
            if (local.putIfAbsent(handler.handlerKey(), handler) != null) {
                throw new IllegalArgumentException("处理器标识重复");
            }
            declared.put(handler.handlerKey(), handler.capability());
        }
        this.bindings = Map.copyOf(local);
        this.capabilities = Map.copyOf(declared);
        this.slots = new Semaphore(capacity);
        this.capacity = capacity;
        this.pollNanos = pollInterval.toNanos();
        this.emptyPollDelay = pollNanos;
        this.maxEmptyPollDelay = Math.max(pollNanos, TimeUnit.SECONDS.toNanos(30));
        this.renewNanos = renewInterval.toNanos();
        this.marginNanos = safetyMargin.toNanos();
        if (statusInterval.isNegative() || statusInterval.isZero()) {
            throw new IllegalArgumentException("实例观察间隔必须为正数");
        }
        this.statusIntervalNanos = statusInterval.toNanos();
        this.observationPool = Executors.newSingleThreadScheduledExecutor();
        this.executionPool = new ThreadPoolExecutor(capacity, capacity, 0, TimeUnit.NANOSECONDS, new LinkedBlockingQueue<>()) {
            @Override
            protected void terminated() {
                executionPoolStopped();
            }
        };
        // 回报并发至多等于业务容量且不排队，慢调用不会占用续租线程或累积无界待发请求。
        this.reportingPool = new ThreadPoolExecutor(capacity, capacity, 0, TimeUnit.NANOSECONDS, new SynchronousQueue<>()) {
            @Override
            protected void terminated() {
                executionPoolStopped();
            }
        };
        this.controlPool = new ScheduledThreadPoolExecutor(capacity + 1) {
            @Override
            protected void terminated() {
                executionPoolStopped();
            }
        };
    }

    public void start() {
        if (closing.get() || !started.compareAndSet(false, true)) {
            throw new IllegalStateException("执行器已启动或关闭");
        }
        try {
            capabilities.forEach((key, capability) -> scheduler.declareHandler(application, key, capability));
            synchronized (lock) {
                if (closing.get()) {
                    throw new IllegalStateException("执行器已关闭");
                }
                observing = true;
                pollingTask = controlPool.scheduleWithFixedDelay(this::pollWhenDue, 0, pollNanos, TimeUnit.NANOSECONDS);
                statusTask = observationPool.scheduleWithFixedDelay(this::requestStatus, 0, statusIntervalNanos, TimeUnit.NANOSECONDS);
            }
        } catch (RuntimeException failure) {
            started.set(false);
            throw failure;
        }
    }

    /** 停止领取及回报等待；已发送请求可能在远端提交，仍在运行的业务须自行退出。 */
    public void shutdown() {
        shutdown(Duration.ZERO);
    }

    /**
     * 停止领取并在指定宽限内等待/重试回报，包含首次及在途回报；不能越过尝试固定期限。
     * 已声明安全续做的执行会收到本地协作停止请求，实际退出后才请求同轮重新分配。
     * 期限到达会尝试中断通信，不证明远端未提交；正在运行的业务仍须自行退出。
     *
     * @param reportGrace 回报重试宽限，不能为负数
     */
    public void shutdown(Duration reportGrace) {
        if (reportGrace.isNegative()) {
            throw new IllegalArgumentException("回报宽限不能为负数");
        }
        synchronized (lock) {
            if (!closing.get()) {
                shutdownDeadline = System.nanoTime() + reportGrace.toNanos();
                closing.set(true);
                shutdownSignal.countDown();
                lock.notifyAll();
            }
        }
        ScheduledFuture<?> task = pollingTask;
        if (task != null) {
            task.cancel(false);
        }
        requestStatus();
        finishIfIdle();
    }

    /**
     * 等待业务、控制、回报及观察资源实际退出；超时不证明业务或远端请求已经停止。
     *
     * @param timeout 本次等待的非负总时限
     * @return 所有自有执行资源均已退出时为 true；忽略中断的在途调用会继续阻止退出成功
     * @throws InterruptedException 等待线程被中断
     */
    public boolean awaitTermination(Duration timeout) throws InterruptedException {
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("等待时间不能为负数");
        }
        long remaining = timeout.toNanos();
        long start = System.nanoTime();
        if (!terminated.await(remaining, TimeUnit.NANOSECONDS)) {
            return false;
        }
        remaining = Math.max(0, remaining - (System.nanoTime() - start));
        if (!executionPool.awaitTermination(remaining, TimeUnit.NANOSECONDS)) {
            return false;
        }
        remaining = Math.max(0, timeout.toNanos() - (System.nanoTime() - start));
        if (!controlPool.awaitTermination(remaining, TimeUnit.NANOSECONDS)) {
            return false;
        }
        remaining = Math.max(0, timeout.toNanos() - (System.nanoTime() - start));
        if (!reportingPool.awaitTermination(remaining, TimeUnit.NANOSECONDS)) {
            return false;
        }
        remaining = Math.max(0, timeout.toNanos() - (System.nanoTime() - start));
        return observationPool.awaitTermination(remaining, TimeUnit.NANOSECONDS);
    }

    /** 生命周期信号只合并成一个待发观察，容量变化由周期快照承接，不按任务建立上报队列。 */
    private void requestStatus() {
        if (!observing || statusFinished.get() || !statusQueued.compareAndSet(false, true)) {
            return;
        }
        try {
            observationPool.execute(this::publishStatus);
        } catch (RejectedExecutionException stopped) {
            statusQueued.set(false);
            if (!statusFinished.get()) {
                LOGGER.log(System.Logger.Level.WARNING, "实例观察执行器已停止");
            }
        }
    }

    private void publishStatus() {
        WorkerStatus snapshot;
        synchronized (lock) {
            snapshot = new WorkerStatus(application, workerId, ++statusSequence, workerPhase(), capacity,
                    capacity - slots.availablePermits(), capabilities);
        }
        try {
            scheduler.reportWorkerStatus(snapshot);
        } catch (RuntimeException failure) {
            LOGGER.log(System.Logger.Level.WARNING, "实例观察未确认，执行规则保持不变");
        } finally {
            if (snapshot.phase() == WorkerPhase.STOPPED) {
                statusFinished.set(true);
                ScheduledFuture<?> task = statusTask;
                if (task != null) {
                    task.cancel(false);
                }
                // 最后一次观察尽力发送，响应丢失由观察时效解释，不为此无限延迟退出。
                observationPool.shutdown();
            }
            statusQueued.set(false);
            if (snapshot.phase() != workerPhase()) {
                requestStatus();
            }
        }
    }

    private WorkerPhase workerPhase() {
        if (stoppedExecutionPools.get() == 3) {
            return WorkerPhase.STOPPED;
        }
        return closing.get() || claimingStopped.get() ? WorkerPhase.DRAINING : WorkerPhase.RUNNING;
    }

    /** 此回调在执行器内部锁下运行，只发通知，不获取 Worker 锁或执行网络调用。 */
    private void executionPoolStopped() {
        if (stoppedExecutionPools.incrementAndGet() != 3) {
            return;
        }
        if (observing) {
            requestStatus();
        } else {
            statusFinished.set(true);
            observationPool.shutdown();
        }
    }

    /** 周期驱动只跳过已确认空领取的等待；执行完成的即时补位仍直接调用 poll。 */
    private void pollWhenDue() {
        long due = nextEmptyPollAt;
        if (due == 0 || System.nanoTime() - due >= 0) {
            poll();
        }
    }

    private void poll() {
        if (closing.get() || claimingStopped.get() || !polling.compareAndSet(false, true)) {
            return;
        }
        try {
            int available;
            synchronized (lock) {
                available = slots.availablePermits() + (pending == null ? 0 : 1);
            }
            for (int i = 0; i < available && !closing.get() && !claimingStopped.get(); i++) {
                if (!pollOne()) {
                    break;
                }
            }
        } finally {
            polling.set(false);
            finishIfIdle();
            if (!closing.get() && !claimingStopped.get() && refillRequested.getAndSet(false)) {
                requestPoll();
            }
        }
    }

    private boolean pollOne() {
        try {
            ClaimWorkRequest request;
            synchronized (lock) {
                if (closing.get() || claimingStopped.get()) {
                    return false;
                }
                if (pending == null) {
                    Map<String, HandlerCapability> eligible = claimCapabilities();
                    if (eligible.isEmpty()) {
                        return false;
                    }
                    if (!slots.tryAcquire()) {
                        return false;
                    }
                    pending = new ClaimWorkRequest(application, workerId, UUID.randomUUID().toString(), eligible, 1, true);
                }
                request = pending;
            }
            long sent = System.nanoTime();
            List<ShardExecutionAssignment> assignments = scheduler.claimShards(request);
            long received = System.nanoTime();
            synchronized (lock) {
                pending = null;
            }
            if (assignments.isEmpty()) {
                nextEmptyPollAt = received + emptyPollDelay;
                if (emptyPollDelay >= maxEmptyPollDelay / 2) {
                    emptyPollDelay = maxEmptyPollDelay;
                } else {
                    emptyPollDelay *= 2;
                }
                slots.release();
                return false;
            }
            resetEmptyPollDelay();
            if (assignments.size() != 1) {
                slots.release();
                throw new IllegalStateException("领取数量超出预留容量");
            }
            ShardExecutionAssignment assignment = assignments.getFirst();
            HandlerBinding<?> binding = bindings.get(assignment.handlerKey());
            long leaseUntil = expiry(assignment.storeTime(), earlier(assignment.leaseExpiresAt(), assignment.deadlineAt()), sent, received);
            long reportUntil = expiry(assignment.storeTime(), assignment.deadlineAt(), sent, received);
            long retainUntil = retentionUntil(assignment.storeTime(), assignment.deadlineAt(), received);
            long releaseUntil = retentionUntil(assignment.storeTime(), earlier(assignment.leaseExpiresAt(), assignment.deadlineAt()), received);
            seen.entrySet().removeIf(entry -> received - entry.getValue() >= 0 && !activeAttempts.contains(entry.getKey()));
            String attemptId = assignment.context().attemptId();
            if (seen.containsKey(attemptId)) {
                slots.release();
                return true;
            }
            if (retainUntil != 0) {
                seen.put(attemptId, retainUntil);
            }
            if (closing.get() || binding == null || !binding.capability().equals(assignment.handlerCapability()) || leaseUntil == 0 || retainUntil == 0) {
                releaseUnstarted(assignment, "本地无法开始执行", releaseUntil);
                slots.release();
                if (!closing.get()) {
                    delayHandler(assignment.handlerKey());
                }
                return false;
            }
            activeAttempts.add(attemptId);
            ActiveExecution execution = new ActiveExecution(assignment, leaseUntil, releaseUntil, reportUntil);
            synchronized (lock) {
                active++;
            }
            try {
                executionPool.execute(() -> execute(binding, execution));
            } catch (RuntimeException failure) {
                synchronized (lock) {
                    active--;
                }
                activeAttempts.remove(attemptId);
                releaseUnstarted(assignment, "本地执行器不可用", releaseUntil);
                slots.release();
                throw failure;
            }
            return true;
        } catch (SchedulerException failure) {
            resetEmptyPollDelay();
            if (failure.getError() != SchedulerError.UNAVAILABLE) {
                discardPending();
                LOGGER.log(System.Logger.Level.WARNING, "领取被拒绝: " + failure.getError());
                if (permanentClaimRefusal(failure.getError())) {
                    stopClaiming(failure.getError());
                }
            }
            return false;
        } catch (RuntimeException failure) {
            resetEmptyPollDelay();
            LOGGER.log(System.Logger.Level.WARNING, "领取结果无法确认");
            return false;
        }
    }

    /** 只有轮询线程更新退避；不可用或得到授权时回到配置的检查周期。 */
    private void resetEmptyPollDelay() {
        emptyPollDelay = pollNanos;
        nextEmptyPollAt = 0;
    }

    /** 仅过滤新的领取请求；尚未确认的 pending 必须保持原能力及身份。调用方持有 lock。 */
    private Map<String, HandlerCapability> claimCapabilities() {
        if (claimBackoffs.isEmpty()) {
            return capabilities;
        }
        long now = System.nanoTime();
        Map<String, HandlerCapability> eligible = new HashMap<>();
        capabilities.forEach((handler, capability) -> {
            ClaimBackoff backoff = claimBackoffs.get(handler);
            if (backoff == null || now - backoff.retryAt() >= 0) {
                eligible.put(handler, capability);
            }
        });
        return eligible;
    }

    private void delayHandler(String handlerKey) {
        if (!capabilities.containsKey(handlerKey)) {
            stopClaiming(SchedulerError.STATE_CONFLICT);
            return;
        }
        long delay;
        synchronized (lock) {
            ClaimBackoff previous = claimBackoffs.get(handlerKey);
            int failures = 1;
            if (previous != null) {
                failures = Math.min(previous.failures() + 1, 6);
            }
            delay = Math.min(CLAIM_COOLDOWN_UNIT << (failures - 1), MAX_CLAIM_COOLDOWN);
            claimBackoffs.put(handlerKey, new ClaimBackoff(failures, System.nanoTime() + delay));
        }
        LOGGER.log(System.Logger.Level.WARNING, "处理器授权暂不可用，workerId=" + workerId + "，handlerKey=" + handlerKey
                + "，领取冷却毫秒=" + TimeUnit.NANOSECONDS.toMillis(delay));
    }

    private static boolean permanentClaimRefusal(SchedulerError error) {
        return error == SchedulerError.ACCESS_DENIED || error == SchedulerError.REQUEST_CONFLICT || error == SchedulerError.NOT_FOUND;
    }

    /** 只关闭新领取入口，不启动回报关闭期限；已有任务继续完成，宿主修正配置后重建实例恢复。 */
    private void stopClaiming(SchedulerError reason) {
        if (!claimingStopped.compareAndSet(false, true)) {
            return;
        }
        ScheduledFuture<?> task = pollingTask;
        if (task != null) {
            task.cancel(false);
        }
        LOGGER.log(System.Logger.Level.WARNING, "已停止新领取，workerId=" + workerId + "，等待宿主处理，原因=" + reason);
        requestStatus();
    }

    private void execute(HandlerBinding<?> binding, ActiveExecution execution) {
        @Nullable ScheduledFuture<?> renewal = null;
        try {
            if (!begin(execution)) {
                return;
            }
            renewal = controlPool.scheduleWithFixedDelay(() -> renew(execution), renewNanos, renewNanos, TimeUnit.NANOSECONDS);
            ReportExecutionRequest report = perform(binding, execution);
            if (report != null) {
                reportUntilResolved(report, execution);
            }
        } finally {
            execution.finished.set(true);
            if (renewal != null) {
                renewal.cancel(false);
            }
            activeAttempts.remove(execution.assignment.context().attemptId());
            slots.release();
            synchronized (lock) {
                active--;
            }
            finishIfIdle();
            if (!closing.get() && !claimingStopped.get()) {
                refillRequested.set(true);
                requestPoll();
            }
        }
    }

    private boolean begin(ActiveExecution execution) {
        if (closing.get() || !execution.authorized()) {
            releaseUnstarted(execution.assignment, "本地尚未开始执行", execution.releaseUntil);
            if (!closing.get()) {
                delayHandler(execution.assignment.handlerKey());
            }
            return false;
        }
        String requestId = UUID.randomUUID().toString();
        boolean attempted = false;
        while (true) {
            if (attempted && (closing.get() || !execution.authorized())) {
                return false;
            }
            attempted = true;
            long sent = System.nanoTime();
            try {
                LeaseRenewal authorization = scheduler.startAttempt(execution.context().attemptId(), workerId, requestId);
                long received = System.nanoTime();
                long validUntil = expiry(authorization.storeTime(), earlier(authorization.leaseExpiresAt(), execution.assignment.deadlineAt()), sent, received);
                if (closing.get() || validUntil == 0 || !execution.authorized()) {
                    execution.valid = false;
                    return false;
                }
                execution.validUntil = validUntil;
                execution.stopRequested = authorization.stopRequested();
                synchronized (lock) {
                    claimBackoffs.remove(execution.assignment.handlerKey());
                }
                return true;
            } catch (SchedulerException failure) {
                if (failure.getError() != SchedulerError.UNAVAILABLE) {
                    LOGGER.log(System.Logger.Level.WARNING, "执行开始未获确认: " + failure.getError());
                    return false;
                }
            } catch (RuntimeException failure) {
                LOGGER.log(System.Logger.Level.WARNING, "执行开始结果未确认");
            }
            if (!waitForRetry()) {
                return false;
            }
        }
    }

    private void releaseUnstarted(ShardExecutionAssignment assignment, String reason, long releaseUntil) {
        long now = System.nanoTime();
        long remaining = releaseUntil - now;
        if (releaseUntil == 0 || remaining <= 0) {
            releaseUntil = 0;
        } else {
            releaseUntil = now + Math.min(remaining, RELEASE_RETRY_WINDOW);
        }
        String requestId = UUID.randomUUID().toString();
        boolean attempted = false;
        while (true) {
            if (attempted && (releaseUntil == 0 || releaseUntil - System.nanoTime() <= 0
                    || (closing.get() && shutdownDeadline - System.nanoTime() <= 0))) {
                LOGGER.log(System.Logger.Level.WARNING, "未开始授权的释放结果未确认");
                return;
            }
            attempted = true;
            try {
                scheduler.releaseNotStarted(assignment.context().attemptId(), workerId, requestId, reason);
                return;
            } catch (SchedulerException failure) {
                if (failure.getError() != SchedulerError.UNAVAILABLE) {
                    LOGGER.log(System.Logger.Level.WARNING, "未开始授权释放被拒绝: " + failure.getError());
                    return;
                }
            } catch (RuntimeException failure) {
                LOGGER.log(System.Logger.Level.WARNING, "未开始授权的释放结果未确认");
            }
            if (!waitForReleaseRetry(releaseUntil)) {
                return;
            }
        }
    }

    private boolean waitForReleaseRetry(long releaseUntil) {
        long remaining = releaseUntil == 0 ? 0 : releaseUntil - System.nanoTime();
        if (closing.get()) {
            remaining = Math.min(remaining, shutdownDeadline - System.nanoTime());
        }
        if (remaining <= 0) {
            LOGGER.log(System.Logger.Level.WARNING, "未开始授权的释放结果未确认");
            return false;
        }
        try {
            long wait = Math.min(pollNanos, remaining);
            if (closing.get()) {
                TimeUnit.NANOSECONDS.sleep(wait);
            } else {
                shutdownSignal.await(wait, TimeUnit.NANOSECONDS);
            }
            return true;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private boolean waitForRetry() {
        try {
            if (closing.get()) {
                long remaining = shutdownDeadline - System.nanoTime();
                if (remaining <= 0) {
                    return false;
                }
                TimeUnit.NANOSECONDS.sleep(Math.min(pollNanos, remaining));
            } else {
                shutdownSignal.await(pollNanos, TimeUnit.NANOSECONDS);
            }
            return true;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private @Nullable ReportExecutionRequest perform(HandlerBinding<?> binding, ActiveExecution execution) {
        if (logs != null) {
            return logs.capture(execution.context(), () -> performInScope(binding, execution));
        }
        return performInScope(binding, execution);
    }

    private @Nullable ReportExecutionRequest performInScope(HandlerBinding<?> binding, ActiveExecution execution) {
        ExecutionOutcome outcome;
        boolean retryable = false;
        boolean yieldRequested = false;
        String detail;
        try {
            execution.checkActive();
            binding.execute(execution.assignment.parameters(), execution);
            outcome = ExecutionOutcome.SUCCEEDED;
            detail = "业务执行完成";
        } catch (ControlFailure failure) {
            observeFailure(execution.context(), failure);
            return null;
        } catch (JobStoppedException stopped) {
            if (!execution.authorized()) {
                return null;
            }
            yieldRequested = execution.isYieldRequested();
            if (execution.stopRequested || yieldRequested) {
                outcome = ExecutionOutcome.STOPPED;
                detail = "业务已响应停止";
            } else {
                observeFailure(execution.context(), stopped);
                outcome = ExecutionOutcome.FAILED;
                detail = "业务异常退出";
            }
        } catch (WindJobFailureException failure) {
            observeFailure(execution.context(), failure);
            outcome = failure.getKind() == WindJobFailureException.Kind.UNCONFIRMED ? ExecutionOutcome.UNCONFIRMED : ExecutionOutcome.FAILED;
            detail = outcome == ExecutionOutcome.UNCONFIRMED ? "业务结果未确认" : "业务执行不可重试";
        } catch (HandlerBinding.ParameterFailure invalid) {
            observeFailure(execution.context(), invalid.getCause());
            outcome = ExecutionOutcome.FAILED;
            detail = "业务参数或执行失败";
        } catch (Exception failure) {
            observeFailure(execution.context(), failure);
            outcome = ExecutionOutcome.FAILED;
            retryable = true;
            detail = "业务执行失败";
        }
        if (!execution.authorized()) {
            return null;
        }
        return new ReportExecutionRequest(execution.assignment.context().attemptId(), workerId, outcome, detail, retryable, yieldRequested);
    }

    private void observeFailure(JobContext context, Throwable failure) {
        if (logs != null) {
            logs.failure(failure);
        }
        try {
            failureObserver.accept(context, failure);
        } catch (RuntimeException observerFailure) {
            LOGGER.log(System.Logger.Level.WARNING, "本地诊断回调失败，原业务结果保持不变，attemptId=" + context.attemptId()
                    + "，errorType=" + observerFailure.getClass().getName());
        }
    }

    private static void logFailure(JobContext context, Throwable failure) {
        LOGGER.log(System.Logger.Level.WARNING, "任务执行未完成，jobKey=" + context.jobKey() + "，runId=" + context.runId()
                + "，shardRunId=" + context.shardRunId() + "，attemptId=" + context.attemptId()
                + "，errorType=" + failure.getClass().getName());
    }

    private void renew(ActiveExecution execution) {
        if (!execution.authorized() || execution.finished.get()) {
            return;
        }
        long sent = System.nanoTime();
        try {
            LeaseRenewal renewal = scheduler.renew(execution.context().attemptId(), workerId);
            long received = System.nanoTime();
            long validUntil = expiry(renewal.storeTime(), earlier(renewal.leaseExpiresAt(), execution.assignment.deadlineAt()), sent, received);
            synchronized (execution) {
                if (execution.valid && !execution.finished.get()) {
                    if (validUntil == 0 || received - execution.validUntil >= 0) {
                        execution.valid = false;
                    } else {
                        execution.validUntil = validUntil;
                        execution.stopRequested |= renewal.stopRequested();
                    }
                }
            }
        } catch (RuntimeException failure) {
            execution.valid = false;
        }
    }

    private void reportUntilResolved(ReportExecutionRequest report, ActiveExecution execution) {
        while (reportRemaining(execution) > 0) {
            try {
                if (sendReport(report, execution)) {
                    return;
                }
                break;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (SchedulerException failure) {
                if (failure.getError() != SchedulerError.UNAVAILABLE) {
                    LOGGER.log(System.Logger.Level.WARNING, "执行回报被拒绝: " + failure.getError());
                    return;
                }
            } catch (RuntimeException failure) {
                LOGGER.log(System.Logger.Level.WARNING, "执行回报结果未确认");
            }
            try {
                waitForReportRetry(execution);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        LOGGER.log(System.Logger.Level.WARNING, "回报等待已结束，执行结果仍未确认，attemptId=" + report.attemptId());
    }

    /** 等待期间可被关闭唤醒；取消 Future 只终止本地等待，不声称实际调用或远端事务已退出。 */
    private boolean sendReport(ReportExecutionRequest report, ActiveExecution execution) throws InterruptedException {
        FutureTask<Void> call = new FutureTask<>(() -> {
            synchronized (lock) {
                if (reportRemaining(execution) <= 0) {
                    throw new SchedulerException(SchedulerError.UNAVAILABLE, "回报窗口已结束");
                }
            }
            scheduler.report(report);
        }, null) {
            @Override
            protected void done() {
                synchronized (lock) {
                    lock.notifyAll();
                }
            }
        };
        try {
            synchronized (lock) {
                if (reportRemaining(execution) <= 0) {
                    return false;
                }
                reportingPool.execute(call);
                while (!call.isDone()) {
                    long remaining = reportRemaining(execution);
                    if (remaining <= 0) {
                        return false;
                    }
                    TimeUnit.NANOSECONDS.timedWait(lock, remaining);
                }
            }
            call.get();
            return true;
        } catch (RejectedExecutionException busy) {
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "回报通信容量暂不可用", busy);
        } catch (ExecutionException failure) {
            Throwable cause = failure.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "回报通信异常", cause);
        } finally {
            if (!call.isDone()) {
                call.cancel(true);
            }
        }
    }

    private long reportRemaining(ActiveExecution execution) {
        boolean stopping = closing.get();
        long now = System.nanoTime();
        long remaining = execution.reportUntil - now;
        if (stopping) {
            remaining = Math.min(remaining, shutdownDeadline - now);
        }
        return remaining;
    }

    /** 关闭信号只收紧等待期限，不提前发起下一次回报。 */
    private void waitForReportRetry(ActiveExecution execution) throws InterruptedException {
        long retryAt = System.nanoTime() + pollNanos;
        synchronized (lock) {
            while (true) {
                long remaining = Math.min(retryAt - System.nanoTime(), reportRemaining(execution));
                if (remaining <= 0) {
                    return;
                }
                TimeUnit.NANOSECONDS.timedWait(lock, remaining);
            }
        }
    }

    private long expiry(Instant sample, Instant expires, long sent, long received) {
        try {
            long elapsed = received - sent;
            long remaining = Duration.between(sample, expires).toNanos();
            if (elapsed < 0 || remaining <= elapsed || remaining - elapsed <= marginNanos) {
                return 0;
            }
            return received + remaining - elapsed - marginNanos;
        } catch (ArithmeticException invalid) {
            return 0;
        }
    }

    private long retentionUntil(Instant sample, Instant deadline, long received) {
        try {
            long remaining = Duration.between(sample, deadline).toNanos();
            if (remaining <= 0) {
                return 0;
            }
            // 不扣往返时间，确保保留期覆盖该固定截止时间的本地上界。
            return received + Math.addExact(remaining, marginNanos);
        } catch (ArithmeticException invalid) {
            return 0;
        }
    }

    private static Instant earlier(Instant first, Instant second) {
        return first.isBefore(second) ? first : second;
    }

    private void discardPending() {
        synchronized (lock) {
            if (pending != null) {
                pending = null;
                slots.release();
            }
        }
    }

    private void requestPoll() {
        try {
            controlPool.execute(this::poll);
        } catch (java.util.concurrent.RejectedExecutionException stopped) {
            if (!closing.get()) {
                throw stopped;
            }
        }
    }

    private void finishIfIdle() {
        if (!closing.get() || polling.get()) {
            return;
        }
        synchronized (lock) {
            if (active != 0 || polling.get()) {
                return;
            }
            discardPending();
            executionPool.shutdown();
            reportingPool.shutdown();
            controlPool.shutdown();
            terminated.countDown();
        }
    }

    private record ClaimBackoff(int failures, long retryAt) {
    }

    private static final class ControlFailure extends SchedulerException {
        private static final long serialVersionUID = 1L;
        private ControlFailure() {
            super(SchedulerError.EXECUTION_EXPIRED, "无法确认执行授权");
        }
    }

    private final class ActiveExecution implements WindJobExecution {
        private final ShardExecutionAssignment assignment;
        private final long releaseUntil;
        private final long reportUntil;
        private final AtomicBoolean finished = new AtomicBoolean();
        private volatile long validUntil;
        private volatile boolean valid = true;
        private volatile boolean stopRequested;

        private ActiveExecution(ShardExecutionAssignment assignment, long validUntil, long releaseUntil, long reportUntil) {
            this.assignment = assignment;
            this.validUntil = validUntil;
            this.releaseUntil = releaseUntil;
            this.reportUntil = reportUntil;
        }

        private boolean authorized() {
            if (!valid || System.nanoTime() - validUntil >= 0) {
                valid = false;
                return false;
            }
            return true;
        }

        private boolean isYieldRequested() {
            HandlerCapability capability = assignment.handlerCapability();
            return closing.get() && capability != null && capability.safeYield();
        }

        @Override
        public JobContext context() {
            return assignment.context();
        }

        @Override
        public boolean isStopRequested() {
            if (!authorized()) {
                throw new ControlFailure();
            }
            return stopRequested || isYieldRequested();
        }
    }
}
