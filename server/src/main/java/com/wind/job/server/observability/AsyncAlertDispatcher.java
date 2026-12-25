package com.wind.job.server.observability;

import com.wind.job.server.spi.JobAlertEvent;
import com.wind.job.server.spi.WindJobAlertNotifier;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 调度事务外的有界异步告警派发器。
 *
 * <p>职责与隔离边界：
 * <ul>
 *   <li>当通知器为 {@link WindJobAlertNotifier#noop()} 时不启动后台线程，{@link #isEnabled()} 返回 {@code false}；</li>
 *   <li>启用时使用有界内存队列承接事务 {@code afterCommit} 回调投递的事件，队列满时仅做纯内存丢弃计数，绝不在事务线程执行同步日志或网络 I/O；</li>
 *   <li>单后台线程串行消费、清理残留中断位并以白名单脱敏字段记录异常，停机超时强制转入 {@code STOPPED} 后不再取件，通知器资源由消费线程退出时唯一释放。</li>
 * </ul>
 */
@NullMarked
public final class AsyncAlertDispatcher implements AutoCloseable {

    public static final int DEFAULT_QUEUE_CAPACITY = 1024;
    private static final long DRAIN_TIMEOUT_MILLIS = 6_000L;
    private static final long DROP_LOG_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final Logger LOG = LoggerFactory.getLogger(AsyncAlertDispatcher.class);

    private final WindJobAlertNotifier notifier;
    private final ServerMetrics metrics;
    private final int capacity;
    private final boolean enabled;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition notEmpty = lock.newCondition();
    private final ArrayDeque<JobAlertEvent> queue;
    private final AtomicBoolean notifierClosed = new AtomicBoolean();
    private final @Nullable Thread worker;
    private State state = State.RUNNING;
    private long pendingDropLogCount;
    private long lastDropLogNanos;

    /**
     * 使用默认队列容量（{@value #DEFAULT_QUEUE_CAPACITY}）创建异步告警派发器。
     *
     * @param notifier 实际告警通道实现
     * @param metrics  本副本运行指标注册表
     */
    public AsyncAlertDispatcher(WindJobAlertNotifier notifier, ServerMetrics metrics) {
        this(notifier, metrics, DEFAULT_QUEUE_CAPACITY);
    }

    /**
     * 使用指定有界队列容量创建异步告警派发器。
     *
     * @param notifier 实际告警通道实现
     * @param metrics  本副本运行指标注册表
     * @param capacity 队列最大缓存事件数（至少为 1）
     */
    public AsyncAlertDispatcher(WindJobAlertNotifier notifier, ServerMetrics metrics, int capacity) {
        if (capacity < 1) {
            throw new IllegalArgumentException("告警队列容量必须为正整数");
        }
        this.notifier = notifier;
        this.metrics = metrics;
        this.capacity = capacity;
        this.enabled = notifier != WindJobAlertNotifier.noop();
        this.queue = new ArrayDeque<>(enabled ? Math.min(capacity, 64) : 1);
        if (enabled) {
            this.lastDropLogNanos = System.nanoTime() - DROP_LOG_INTERVAL_NANOS;
            this.worker = Thread.ofPlatform().name("wind-job-alert-dispatcher").daemon(true).start(this::runLoop);
        } else {
            this.worker = null;
        }
    }

    /**
     * 返回不执行任何告警采集与投递的轻量无操作派发器。
     *
     * @param metrics 本副本运行指标注册表
     * @return 无操作告警派发器
     */
    public static AsyncAlertDispatcher noop(ServerMetrics metrics) {
        return new AsyncAlertDispatcher(WindJobAlertNotifier.noop(), metrics);
    }

    /**
     * 判断当前副本是否已配置有效的告警通知器（未启用时协调器可跳过告警原因补充查询）。
     *
     * @return 已配置非空操作通知器时返回 {@code true}
     */
    public boolean isEnabled() {
        return enabled;
    }

    /**
     * 非阻塞入队一条告警事件。队列已满或派发器已停止接收时仅递增 {@code dropped} 计数并立即返回，不在调用线程输出同步日志。
     *
     * @param event 已提交事务生成的告警事件
     */
    public void publish(JobAlertEvent event) {
        if (!enabled) {
            return;
        }
        boolean dropped = false;
        lock.lock();
        try {
            if (state != State.RUNNING || queue.size() >= capacity) {
                pendingDropLogCount++;
                dropped = true;
            } else {
                queue.addLast(event);
                notEmpty.signal();
            }
        } finally {
            lock.unlock();
        }
        if (dropped) {
            metrics.recordAlertOutcome(ServerMetrics.AlertOutcome.DROPPED);
        }
    }

    private void runLoop() {
        try {
            while (true) {
                JobAlertEvent next = null;
                long dropsToReport = 0L;
                lock.lock();
                try {
                    while (queue.isEmpty() && state == State.RUNNING) {
                        try {
                            notEmpty.await();
                        } catch (InterruptedException ignored) {
                            // 仅在显式转入 STOPPED 后退出，忽略自定义通知器残留或外部误触发的中断信号。
                            if (state == State.STOPPED) {
                                break;
                            }
                        }
                    }
                    long now = System.nanoTime();
                    if (pendingDropLogCount > 0
                            && (state != State.RUNNING || now - lastDropLogNanos >= DROP_LOG_INTERVAL_NANOS)) {
                        dropsToReport = pendingDropLogCount;
                        pendingDropLogCount = 0L;
                        lastDropLogNanos = now;
                    }
                    if (state == State.STOPPED || (state == State.DRAINING && queue.isEmpty())) {
                        if (dropsToReport == 0L && pendingDropLogCount > 0) {
                            dropsToReport = pendingDropLogCount;
                            pendingDropLogCount = 0L;
                        }
                        if (dropsToReport > 0L) {
                            logDroppedSummary(dropsToReport);
                        }
                        return;
                    }
                    if (!queue.isEmpty()) {
                        next = queue.removeFirst();
                    }
                } finally {
                    lock.unlock();
                }
                if (dropsToReport > 0L) {
                    logDroppedSummary(dropsToReport);
                }
                if (next != null) {
                    deliver(next);
                }
            }
        } finally {
            closeNotifierOnce();
        }
    }

    private void deliver(JobAlertEvent event) {
        try {
            notifier.notify(event);
            metrics.recordAlertOutcome(ServerMetrics.AlertOutcome.SENT);
        } catch (AlertDeliveryException deliveryFailure) {
            metrics.recordAlertOutcome(ServerMetrics.AlertOutcome.FAILED);
            LOG.warn("告警事件投递失败: eventId={}, type={}, app={}, job={}, runId={}, diagnostic={}",
                    event.eventId(), event.type(), event.appCode(), event.jobCode(), event.runId(),
                    deliveryFailure.safeDiagnostic());
        } catch (Throwable failure) {
            metrics.recordAlertOutcome(ServerMetrics.AlertOutcome.FAILED);
            if (failure instanceof VirtualMachineError vmError) {
                throw vmError;
            }
            // 仅记录异常类名与事件白名单标识，避免不可信 getMessage() 抛错或泄露外部 URL 中的密钥与令牌。
            LOG.warn("告警事件投递异常: eventId={}, type={}, app={}, job={}, runId={}, exception={}",
                    event.eventId(), event.type(), event.appCode(), event.jobCode(), event.runId(),
                    failure.getClass().getName());
        } finally {
            scrubInterruptIfStillActive();
        }
    }

    private void scrubInterruptIfStillActive() {
        lock.lock();
        try {
            if (state != State.STOPPED) {
                Thread.interrupted();
            }
        } finally {
            lock.unlock();
        }
    }

    private static void logDroppedSummary(long count) {
        LOG.warn("异步告警队列满载或已进入停机阶段，累计丢弃告警事件 count={}", count);
    }

    /**
     * 停止接收新告警，最多等待 {@value #DRAIN_TIMEOUT_MILLIS} 毫秒排空已入队事件；超时后强制停止取件并中断在途投递。
     */
    @Override
    public void close() {
        lock.lock();
        try {
            if (state != State.RUNNING) {
                return;
            }
            state = State.DRAINING;
            notEmpty.signalAll();
        } finally {
            lock.unlock();
        }
        if (worker == null) {
            closeNotifierOnce();
            return;
        }
        try {
            worker.join(DRAIN_TIMEOUT_MILLIS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        int abandoned = 0;
        boolean stillRunning;
        lock.lock();
        try {
            stillRunning = worker.isAlive();
            if (stillRunning || !queue.isEmpty()) {
                state = State.STOPPED;
                abandoned = queue.size();
                queue.clear();
                notEmpty.signalAll();
            }
        } finally {
            lock.unlock();
        }
        for (int i = 0; i < abandoned; i++) {
            metrics.recordAlertOutcome(ServerMetrics.AlertOutcome.DROPPED);
        }
        if (stillRunning) {
            worker.interrupt();
            try {
                worker.join(200);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void closeNotifierOnce() {
        if (notifierClosed.compareAndSet(false, true) && notifier instanceof AutoCloseable closeable) {
            try {
                closeable.close();
            } catch (Throwable ignored) {
                LOG.debug("关闭告警通知器出现异常: {}", closeable.getClass().getName());
            }
        }
    }

    private enum State {
        RUNNING,
        DRAINING,
        STOPPED
    }
}
