package com.wind.tianshu.client;

import com.wind.tianshu.WindJobExecution;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.JobStoppedException;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.exception.WindJobFailureException;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobContext;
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
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 常驻应用内的分片执行器。调用端必须为通信实现配置有限超时。
 *
 * @author wuxp
 * @since 2026-10-29
 */
@NullMarked
public final class WindJobWorker {

    private static final System.Logger LOGGER = System.getLogger(WindJobWorker.class.getName());

    private final SchedulerClient scheduler;
    private final String application;
    private final String workerId;
    private final Map<String, HandlerBinding<?>> bindings;
    private final Map<String, HandlerCapability> capabilities;
    private final Semaphore slots;
    private final long pollNanos;
    private final long renewNanos;
    private final long marginNanos;
    private final ExecutorService executionPool;
    private final ScheduledExecutorService controlPool;
    private final ConcurrentHashMap<String, Long> seen = new ConcurrentHashMap<>();
    private final java.util.Set<String> activeAttempts = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closing = new AtomicBoolean();
    private final AtomicBoolean polling = new AtomicBoolean();
    private final AtomicBoolean refillRequested = new AtomicBoolean();
    private final CountDownLatch shutdownSignal = new CountDownLatch(1);
    private final CountDownLatch terminated = new CountDownLatch(1);
    private final Object lock = new Object();
    private @Nullable ClaimWorkRequest pending;
    private int active;
    private volatile long shutdownDeadline;
    private @Nullable ScheduledFuture<?> pollingTask;

    public WindJobWorker(SchedulerClient scheduler, String application, String workerId, List<HandlerBinding<?>> handlers,
                         int capacity, Duration pollInterval, Duration renewInterval, Duration safetyMargin) {
        if (application.isBlank() || workerId.isBlank() || capacity < 1 || handlers.isEmpty()
                || pollInterval.isNegative() || pollInterval.isZero() || renewInterval.isNegative() || renewInterval.isZero()
                || safetyMargin.isNegative()) {
            throw new IllegalArgumentException("应用、实例、处理器、容量和时间配置不合法");
        }
        this.scheduler = scheduler;
        this.application = application;
        this.workerId = workerId;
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
        this.pollNanos = pollInterval.toNanos();
        this.renewNanos = renewInterval.toNanos();
        this.marginNanos = safetyMargin.toNanos();
        this.executionPool = Executors.newFixedThreadPool(capacity);
        this.controlPool = Executors.newScheduledThreadPool(capacity + 1);
    }

    public void start() {
        if (closing.get() || !started.compareAndSet(false, true)) {
            throw new IllegalStateException("执行器已启动或关闭");
        }
        try {
            capabilities.forEach((key, capability) -> scheduler.declareHandler(application, key, capability));
            pollingTask = controlPool.scheduleWithFixedDelay(this::poll, 0, pollNanos, TimeUnit.NANOSECONDS);
        } catch (RuntimeException failure) {
            started.set(false);
            throw failure;
        }
    }

    /** 停止领取；无法确认的回报不再等待重试。 */
    public void shutdown() {
        shutdown(Duration.ZERO);
    }

    /**
     * 停止领取并在指定宽限内继续重试未确认回报；正在运行的业务仍须自行退出。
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
            }
        }
        ScheduledFuture<?> task = pollingTask;
        if (task != null) {
            task.cancel(false);
        }
        finishIfIdle();
    }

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
        return controlPool.awaitTermination(remaining, TimeUnit.NANOSECONDS);
    }

    private void poll() {
        if (closing.get() || !polling.compareAndSet(false, true)) {
            return;
        }
        try {
            int available;
            synchronized (lock) {
                available = slots.availablePermits() + (pending == null ? 0 : 1);
            }
            for (int i = 0; i < available && !closing.get(); i++) {
                if (!pollOne()) {
                    break;
                }
            }
        } finally {
            polling.set(false);
            finishIfIdle();
            if (!closing.get() && refillRequested.getAndSet(false)) {
                requestPoll();
            }
        }
    }

    private boolean pollOne() {
        try {
            ClaimWorkRequest request;
            synchronized (lock) {
                if (pending == null) {
                    if (!slots.tryAcquire()) {
                        return false;
                    }
                    pending = new ClaimWorkRequest(application, workerId, UUID.randomUUID().toString(), capabilities, 1, true);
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
                slots.release();
                return false;
            }
            if (assignments.size() != 1) {
                slots.release();
                throw new IllegalStateException("领取数量超出预留容量");
            }
            ShardExecutionAssignment assignment = assignments.getFirst();
            HandlerBinding<?> binding = bindings.get(assignment.handlerKey());
            long leaseUntil = expiry(assignment.storeTime(), earlier(assignment.leaseExpiresAt(), assignment.deadlineAt()), sent, received);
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
                return false;
            }
            activeAttempts.add(attemptId);
            ActiveExecution execution = new ActiveExecution(assignment, leaseUntil, releaseUntil);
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
            if (failure.getError() != SchedulerError.UNAVAILABLE) {
                discardPending();
                LOGGER.log(System.Logger.Level.WARNING, "领取被拒绝: " + failure.getError());
            }
            return false;
        } catch (RuntimeException failure) {
            LOGGER.log(System.Logger.Level.WARNING, "领取结果无法确认");
            return false;
        }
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
                reportUntilResolved(report);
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
            if (!closing.get()) {
                refillRequested.set(true);
                requestPoll();
            }
        }
    }

    private boolean begin(ActiveExecution execution) {
        if (closing.get() || !execution.authorized()) {
            releaseUnstarted(execution.assignment, "本地尚未开始执行", execution.releaseUntil);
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
        ExecutionOutcome outcome;
        boolean retryable = false;
        String detail;
        try {
            execution.checkActive();
            binding.execute(execution.assignment.parameters(), execution);
            outcome = ExecutionOutcome.SUCCEEDED;
            detail = "业务执行完成";
        } catch (ControlFailure failure) {
            return null;
        } catch (JobStoppedException stopped) {
            if (!execution.authorized()) {
                return null;
            }
            if (execution.stopRequested) {
                outcome = ExecutionOutcome.STOPPED;
                detail = "业务已响应停止";
            } else {
                outcome = ExecutionOutcome.FAILED;
                detail = "业务异常退出";
            }
        } catch (WindJobFailureException failure) {
            outcome = failure.getKind() == WindJobFailureException.Kind.UNCONFIRMED ? ExecutionOutcome.UNCONFIRMED : ExecutionOutcome.FAILED;
            detail = outcome == ExecutionOutcome.UNCONFIRMED ? "业务结果未确认" : "业务执行不可重试";
        } catch (HandlerBinding.ParameterFailure invalid) {
            outcome = ExecutionOutcome.FAILED;
            detail = "业务参数或执行失败";
        } catch (Exception failure) {
            outcome = ExecutionOutcome.FAILED;
            retryable = true;
            detail = "业务执行失败";
        }
        if (!execution.authorized()) {
            return null;
        }
        return new ReportExecutionRequest(execution.assignment.context().attemptId(), workerId, outcome, detail, retryable);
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

    private void reportUntilResolved(ReportExecutionRequest report) {
        boolean firstAttempt = true;
        while (true) {
            if (!firstAttempt && closing.get() && shutdownDeadline - System.nanoTime() <= 0) {
                LOGGER.log(System.Logger.Level.WARNING, "关闭时执行回报仍未确认");
                return;
            }
            firstAttempt = false;
            try {
                scheduler.report(report);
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
                waitForReportRetry();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /** 关闭信号只收紧等待期限，不提前发起下一次回报。 */
    private void waitForReportRetry() throws InterruptedException {
        long retryAt = System.nanoTime() + pollNanos;
        while (true) {
            long now = System.nanoTime();
            long remaining = retryAt - now;
            boolean stopping = closing.get();
            if (stopping) {
                remaining = Math.min(remaining, shutdownDeadline - now);
            }
            if (remaining <= 0) {
                return;
            }
            if (stopping) {
                TimeUnit.NANOSECONDS.sleep(remaining);
            } else {
                shutdownSignal.await(remaining, TimeUnit.NANOSECONDS);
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
            controlPool.shutdown();
            terminated.countDown();
        }
    }

    private static final class ControlFailure extends SchedulerException {
        private static final long serialVersionUID = 1L;
        private ControlFailure() {
            super(SchedulerError.EXECUTION_EXPIRED, "无法确认执行授权");
        }
    }

    private static final class ActiveExecution implements WindJobExecution {
        private final ShardExecutionAssignment assignment;
        private final long releaseUntil;
        private final AtomicBoolean finished = new AtomicBoolean();
        private volatile long validUntil;
        private volatile boolean valid = true;
        private volatile boolean stopRequested;

        private ActiveExecution(ShardExecutionAssignment assignment, long validUntil, long releaseUntil) {
            this.assignment = assignment;
            this.validUntil = validUntil;
            this.releaseUntil = releaseUntil;
        }

        private boolean authorized() {
            if (!valid || System.nanoTime() - validUntil >= 0) {
                valid = false;
                return false;
            }
            return true;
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
            return stopRequested;
        }
    }
}
