package com.wind.job.client;

import com.wind.job.core.exception.WindJobException;
import com.wind.job.core.protocol.AttemptLogBatch;
import com.wind.job.core.protocol.ShardAttemptDirective;
import com.wind.job.core.protocol.ShardAttemptId;
import com.wind.job.core.protocol.ShardExecutionTask;
import com.wind.job.core.protocol.WindProtocolException;
import com.wind.job.core.protocol.WorkerCompleteRequest;
import com.wind.job.core.protocol.WorkerHeartbeatRequest;
import com.wind.job.core.protocol.WorkerHeartbeatResponse;
import com.wind.job.core.protocol.WorkerRegisterRequest;
import com.wind.job.core.protocol.WorkerRegisterResponse;
import com.wind.job.core.protocol.enums.ProtocolErrorCode;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * 串行执行注册与心跳，按注册代次通知拉取线程。每个租约独立计时，注册成功不替代续租。
 * 终态回报可并发进行，但须先等待已采集增量日志的那次心跳。
 */
@NullMarked
final class WorkerHeartbeatSession implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(WorkerHeartbeatSession.class);

    // 两份 64 KiB 日志即使 JSON 转义膨胀六倍也能为租约列表保留空间。
    private static final int MAX_CHUNKS = 2;
    private static final long FIRST_RETRY_MILLIS = 200;
    private static final long MAX_RETRY_MILLIS = 30_000;
    private static final long RETURN_TIMEOUT_SECONDS = 5;
    private static final long REPORT_RETRY_MILLIS = 100;

    private final WindWorkerTransport transport;
    private final WorkerRegisterRequest registration;
    private final @Nullable Duration intervalLimit;
    private final Map<ShardAttemptId, ShardExecution> running = new ConcurrentHashMap<>();
    private final ExecutorService heartbeat = Executors.newSingleThreadExecutor(Thread.ofVirtual().name("wind-job-heartbeat").factory());
    private final ScheduledThreadPoolExecutor timers = new ScheduledThreadPoolExecutor(1,
            Thread.ofPlatform().name("wind-job-lease").daemon(true).factory());

    private volatile long leaseMillis;
    private volatile long intervalMillis;
    private volatile boolean registered;
    private volatile boolean closed;
    private long generation;
    private long sequence;

    WorkerHeartbeatSession(WindWorkerTransport transport, WorkerRegisterRequest registration, @Nullable Duration intervalLimit) {
        this.transport = transport;
        this.registration = registration;
        this.intervalLimit = intervalLimit;
        timers.setRemoveOnCancelPolicy(true);
    }

    /**
     * 首次注册同步反馈契约错误，暂时不可达则把后续重试交给独立虚拟线程。
     *
     * @throws WindJobException 服务端拒绝注册或首次请求被中断
     */
    void start() {
        try {
            boolean accepted = register(false);
            heartbeat.execute(() -> maintain(accepted));
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new WindJobException("Worker 注册被中断", ex);
        }
    }

    boolean isRegistered() {
        return registered && !closed;
    }

    /**
     * 成功后重置会话序号并开放拉取，失败不会错误唤醒等待注册的线程。
     *
     * @param background 是否处于已启动后的后台自愈阶段；后台阶段遇到任何瞬时或网关拒绝均保留守护循环继续退避重试
     * @return 注册已确认返回 true，暂未成功返回 false
     * @throws InterruptedException 等待注册被中断
     * @throws WindProtocolException 首次同步启动阶段服务端明确拒绝契约或凭证
     */
    private boolean register(boolean background) throws InterruptedException {
        WorkerRegisterResponse response;
        try {
            response = transport.register(registration);
        } catch (InterruptedException ex) {
            throw ex;
        } catch (IOException | RuntimeException ex) {
            if (!background) {
                if (ex instanceof WindProtocolException rejection && !isTransientStatus(rejection.getHttpStatus())) {
                    throw rejection;
                }
                if (ex instanceof RuntimeException runtime && !(ex instanceof WindProtocolException)) {
                    throw runtime;
                }
            }
            if (!closed) {
                LOG.warn("调度服务暂不可用或注册未就绪，后台退避重试注册，workerId={}", registration.workerId(), ex);
            }
            return false;
        }
        synchronized (this) {
            leaseMillis = response.leaseMillis();
            intervalMillis = response.heartbeatIntervalMillis();
            if (intervalLimit != null) {
                intervalMillis = Math.min(intervalMillis, intervalLimit.toMillis());
            }
            generation++;
            sequence = 0;
            registered = true;
            notifyAll();
        }
        return true;
    }

    private static boolean isTransientStatus(int httpStatus) {
        return httpStatus >= 500 || httpStatus == 408 || httpStatus == 429;
    }

    /**
     * 网络等待不得占用会话锁。拉取线程发现注册丢失时可提前唤醒心跳循环。
     *
     * @param initialSuccess 首次同步注册是否已获确认
     */
    private void maintain(boolean initialSuccess) {
        long retryMillis = initialSuccess ? 0 : FIRST_RETRY_MILLIS;
        try {
            while (!closed) {
                if (!registered) {
                    if (retryMillis > 0) {
                        Thread.sleep(retryMillis);
                    }
                    if (!register(true)) {
                        retryMillis = nextRetry(retryMillis);
                        continue;
                    }
                    retryMillis = 0;
                }
                synchronized (this) {
                    if (registered && !closed) {
                        wait(intervalMillis);
                    }
                }
                if (registered && !closed) {
                    pulse();
                }
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 重试间隔从 200 毫秒升至 500 毫秒，此后倍增至 30 秒。
     *
     * @param previous 上次等待毫秒数，0 表示立即重注册
     * @return 下次重试前的等待毫秒数
     */
    private static long nextRetry(long previous) {
        if (previous == 0) {
            return FIRST_RETRY_MILLIS;
        }
        if (previous == FIRST_RETRY_MILLIS) {
            return 500;
        }
        return Math.min(previous * 2, MAX_RETRY_MILLIS);
    }

    /**
     * 等待当前进程在 Server 完成注册。关闭时由拉取线程的中断结束等待。
     *
     * @return 本次拉取所属的本地会话代次
     * @throws InterruptedException 拉取线程停止
     */
    synchronized long awaitRegistration() throws InterruptedException {
        while (!registered) {
            wait();
        }
        return generation;
    }

    /**
     * 只处理当前会话的未注册响应，避免旧轮询导致新会话反复重置心跳序号。
     *
     * @param observed 发起请求时的本地会话代次
     */
    synchronized void unregistered(long observed) {
        if (observed == generation && registered) {
            registered = false;
            notifyAll();
        }
    }

    /**
     * 为随本轮心跳上传的日志建立回报屏障，确认服务端返回完整尝试标识集合后才更新本地租约。
     *
     * @throws InterruptedException 停机中断心跳
     */
    private void pulse() throws InterruptedException {
        CountDownLatch pending = new CountDownLatch(1);
        try {
            Map<ShardAttemptId, ShardExecution> snapshot = Map.copyOf(running);
            WorkerHeartbeatRequest request = new WorkerHeartbeatRequest(registration.namespace(),
                    registration.appCode(), registration.workerId(), ++sequence, List.copyOf(snapshot.keySet()),
                    collectLogs(snapshot.values(), pending));
            WorkerHeartbeatResponse response = transport.heartbeat(request);
            Set<ShardAttemptId> remaining = new HashSet<>(snapshot.keySet());
            for (ShardAttemptDirective command : response.directives()) {
                if (!remaining.remove(command.attemptId())) {
                    throw new IOException("心跳指令缺失、尝试未知或重复");
                }
            }
            if (!remaining.isEmpty()) {
                throw new IOException("心跳缺少在途尝试指令");
            }
            for (ShardAttemptDirective command : response.directives()) {
                snapshot.get(command.attemptId()).apply(command.directive());
            }
        } catch (IOException | RuntimeException ex) {
            if (ex instanceof WindProtocolException rejection
                    && rejection.getProtocolErrorCode() == ProtocolErrorCode.WORKER_UNREGISTERED) {
                unregistered(generation);
            } else if (!closed) {
                LOG.warn("续租失败，workerId={}", registration.workerId(), ex);
            }
        } finally {
            pending.countDown();
        }
    }

    /**
     * 只取走本次心跳预算允许的日志，剩余日志留作下轮增量或完成回报。
     *
     * @param executions 发送心跳时的在途快照
     * @param delivery 本轮日志上传结束时释放的信号
     * @return 已从执行缓冲区移出的非空日志块
     */
    private static List<AttemptLogBatch> collectLogs(Collection<ShardExecution> executions, CountDownLatch delivery) {
        List<AttemptLogBatch> batches = new ArrayList<>();
        for (ShardExecution execution : executions) {
            List<String> lines = execution.drainLogs(delivery);
            if (!lines.isEmpty()) {
                batches.add(new AttemptLogBatch(execution.attemptId(), lines));
                if (batches.size() == MAX_CHUNKS) {
                    break;
                }
            }
        }
        return batches;
    }

    /**
     * 领取后立即纳入心跳与本地自围栏，排队等待业务线程的时间同样计入租约。
     *
     * @param task 当前进程领取的任务
     * @return 新的执行状态，重复尝试标识或已经关闭时为空
     */
    synchronized @Nullable ShardExecution track(ShardExecutionTask task) {
        if (closed) {
            return null;
        }
        ShardExecution execution = new ShardExecution(registration.namespace(), registration.appCode(),
                registration.workerId(), task, timers, leaseMillis, intervalMillis);
        if (running.putIfAbsent(task.attemptId(), execution) != null) {
            return null;
        }
        execution.checkLease();
        return execution;
    }

    /**
     * 等待前一批增量日志送达后提交终态，回报结束或重试耗尽才将该代次移出心跳快照。
     *
     * @param execution 需要释放的租约
     * @param request 已封存结果，空值表示已归还或失效
     */
    void finish(ShardExecution execution, @Nullable WorkerCompleteRequest request) {
        // 业务可能自行恢复了中断位，先完成本代次的回报，再交还调用方原有的中断状态。
        boolean interrupted = Thread.interrupted();
        try {
            if (request != null && !closed) {
                long started = System.nanoTime();
                execution.awaitLogDelivery();
                report(request, started, false);
            }
        } catch (InterruptedException ex) {
            interrupted = true;
        } finally {
            running.remove(execution.attemptId(), execution);
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * 网络故障和服务端临时失败可重试同一代次。采纳与围栏拒绝都表示结果已确定。
     *
     * @param request 不可变的终态回报
     * @param started 用于计算重试窗口的起点，含等待在途心跳的时间
     * @param shutdownReport 是否由停机快照接管回报，关闭后常规回报不得继续重试
     */
    private void report(WorkerCompleteRequest request, long started, boolean shutdownReport) {
        long budget = TimeUnit.MILLISECONDS.toNanos(leaseMillis);
        do {
            if (closed && !shutdownReport) {
                return;
            }
            try {
                transport.complete(request);
                return;
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                return;
            } catch (IOException | RuntimeException ex) {
                if (closed && !shutdownReport) {
                    return;
                }
                boolean serverFailure = ex instanceof WindProtocolException rejection && rejection.getHttpStatus() >= 500;
                boolean retryable = serverFailure || ex instanceof IOException;
                long remaining = budget - (System.nanoTime() - started);
                if (!retryable || remaining <= TimeUnit.MILLISECONDS.toNanos(REPORT_RETRY_MILLIS)) {
                    LOG.error("回报未获确认，runId={}, shardIndex={}", request.attemptId().runId(),
                            request.attemptId().shardIndex(), ex);
                    return;
                }
                try {
                    Thread.sleep(REPORT_RETRY_MILLIS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        } while (!Thread.currentThread().isInterrupted() && System.nanoTime() - started < budget);
    }

    /**
     * 停机排空已到期，不再等待在途心跳，优先并发归还或重放已封存的结果。
     */
    @Override
    public void close() {
        List<ShardExecution> unfinished;
        synchronized (this) {
            // 先留住本次需要归还的快照，防止并发结束的任务看到 closed 后跳过回报并从集合移除。
            unfinished = List.copyOf(running.values());
            closed = true;
        }
        heartbeat.shutdownNow();
        if (unfinished.isEmpty()) {
            timers.shutdownNow();
            return;
        }
        ExecutorService reports = Executors.newVirtualThreadPerTaskExecutor();
        try {
            for (ShardExecution execution : unfinished) {
                WorkerCompleteRequest request = execution.returnLease();
                if (request != null) {
                    reports.execute(() -> report(request, System.nanoTime(), true));
                }
            }
            reports.shutdown();
            reports.awaitTermination(RETURN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        } finally {
            timers.shutdownNow();
            reports.shutdownNow();
        }
    }
}
