package com.wind.job.client;

import com.wind.job.core.WindJobContext;
import com.wind.job.core.WindJobHandler;
import com.wind.job.core.enums.AttemptStatus;
import com.wind.job.core.exception.WindJobNonRetryableException;
import com.wind.job.core.protocol.ProtocolPreconditions;
import com.wind.job.core.protocol.ShardAttemptId;
import com.wind.job.core.protocol.ShardExecutionTask;
import com.wind.job.core.protocol.WorkerCompleteRequest;
import com.wind.job.core.protocol.enums.AttemptDirective;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * 单个租约的执行与回报状态。业务线程、心跳与停机线程共享同一代次，终态生成后只能原样重放。
 * 失联和停止计时独立于网络请求，避免阻塞中的心跳推迟自围栏。
 */
@NullMarked
final class ShardExecution {

    private static final int MAX_ERROR_LENGTH = 2048;
    private static final int MAX_MESSAGE_LENGTH = 512;

    private final String namespace;
    private final String appCode;
    private final String workerId;
    private final ShardExecutionTask task;
    private final AttemptLogBuffer logs = new AttemptLogBuffer();
    private final ScheduledExecutorService timers;
    private final long leaseNanos;
    private final long graceMillis;

    private volatile AttemptDirective directive = AttemptDirective.CONTINUE;
    private volatile boolean shutdown;
    private long renewedAtNanos = System.nanoTime();
    private @Nullable ScheduledFuture<?> deadline;
    private volatile @Nullable CountDownLatch pendingLogs;
    private @Nullable Thread owner;
    private boolean interrupted;
    private @Nullable WorkerCompleteRequest completion;

    ShardExecution(String appCode, String workerId, ShardExecutionTask task, ScheduledExecutorService timers,
                   long leaseMillis, long graceMillis) {
        this(ProtocolPreconditions.DEFAULT_NAMESPACE, appCode, workerId, task, timers, leaseMillis, graceMillis);
    }

    ShardExecution(String namespace, String appCode, String workerId, ShardExecutionTask task,
                   ScheduledExecutorService timers, long leaseMillis, long graceMillis) {
        this.namespace = ProtocolPreconditions.normalizeNamespace(namespace);
        this.appCode = appCode;
        this.workerId = workerId;
        this.task = task;
        this.timers = timers;
        this.leaseNanos = TimeUnit.MILLISECONDS.toNanos(leaseMillis);
        this.graceMillis = graceMillis;
    }

    ShardAttemptId attemptId() {
        return task.attemptId();
    }

    /**
     * 从最后一次确认起计算失联截止时刻，续租只推进时间戳，已有定时器到期后再补足剩余时间。
     */
    synchronized void checkLease() {
        if (shutdown || completion != null || directive != AttemptDirective.CONTINUE) {
            return;
        }
        long remaining = leaseNanos - (System.nanoTime() - renewedAtNanos);
        if (remaining <= 0) {
            apply(AttemptDirective.FENCED);
        } else {
            deadline = timers.schedule(this::checkLease, remaining, TimeUnit.NANOSECONDS);
        }
    }

    /**
     * 首次停止只请求协作，后续重复指令不会延长宽限期。已失效的代次不可通过续租复活。
     *
     * @param next 当前尝试对应的执行控制指令
     */
    synchronized void apply(AttemptDirective next) {
        if (shutdown || completion != null) {
            return;
        }
        if (directive != AttemptDirective.CONTINUE) {
            if (next == AttemptDirective.FENCED) {
                directive = next;
            }
            return;
        }
        if (next == AttemptDirective.CONTINUE) {
            renewedAtNanos = System.nanoTime();
            return;
        }
        directive = next;
        cancelDeadline();
        deadline = timers.schedule(this::interruptOwner, graceMillis, TimeUnit.MILLISECONDS);
    }

    /**
     * 判断归属和发出中断必须与业务线程解绑互斥，防止平台线程已开始执行下一个任务。
     */
    private synchronized void interruptOwner() {
        if (owner != null && !interrupted) {
            interrupted = true;
            owner.interrupt();
        }
    }

    private void cancelDeadline() {
        if (deadline != null) {
            deadline.cancel(false);
            deadline = null;
        }
    }

    /**
     * 在封存终态所用的锁内取走日志，只有确实带走本次尝试日志的心跳才能延迟回报。
     *
     * @param delivery 本轮心跳请求完成信号
     * @return 待发送的增量，已经封存则为空
     */
    synchronized List<String> drainLogs(CountDownLatch delivery) {
        if (completion != null) {
            return List.of();
        }
        List<String> lines = logs.drain();
        if (!lines.isEmpty()) {
            pendingLogs = delivery;
        }
        return lines;
    }

    /**
     * 终态封存后等待最后一批在途日志，最多等待一个租约周期。
     *
     * @throws InterruptedException 等待期间被中断
     */
    void awaitLogDelivery() throws InterruptedException {
        CountDownLatch pending = pendingLogs;
        if (pending != null) {
            pending.await(leaseNanos, TimeUnit.NANOSECONDS);
        }
    }

    /**
     * 将处理器和拦截器的所有异常封存为本次尝试的失败。终态归还或代次失效后不再执行。
     *
     * @param handler      本地处理器，缺失时不可重试
     * @param interceptors 已冻结的拦截器链
     * @param activeLogs   当前线程的日志采集入口
     * @return 终态回报，空值表示已失效或停机流程负责回报
     * @throws VirtualMachineError 封存失败状态后交给调用方回报并继续抛出
     */
    @Nullable WorkerCompleteRequest execute(@Nullable WindJobHandler handler,
                                            List<WindJobExecutionInterceptor> interceptors,
                                            ThreadLocal<AttemptLogBuffer> activeLogs) {
        synchronized (this) {
            if (shutdown || directive == AttemptDirective.FENCED) {
                return null;
            }
            if (directive != AttemptDirective.CONTINUE) {
                return finish(AttemptStatus.CANCELLED, false, null);
            }
            owner = Thread.currentThread();
        }
        try {
            invoke(handler, interceptors, activeLogs);
            return finish(AttemptStatus.SUCCEEDED, false, null);
        } catch (Throwable ex) {
            boolean retryable = !(ex instanceof Error || ex instanceof WindJobNonRetryableException);
            String summary;
            try {
                summary = archive(ex);
            } catch (Throwable diagnostic) {
                // 业务异常可重写 getMessage 等方法。诊断失败也要封存原异常并停止续租。
                summary = ex.getClass().getName() + "，异常详情读取失败 " + diagnostic.getClass().getName();
                logs.append(summary);
                if (diagnostic instanceof VirtualMachineError fatal) {
                    finish(AttemptStatus.FAILED, false, summary);
                    throw fatal;
                }
            }
            WorkerCompleteRequest result = finish(AttemptStatus.FAILED, retryable, summary);
            if (ex instanceof VirtualMachineError fatal) {
                throw fatal;
            }
            return result;
        } finally {
            synchronized (this) {
                owner = null;
                if (interrupted) {
                    // 处理器可能恢复中断位，不能让本次停止中断后续回报或复用线程上的下一项业务。
                    Thread.interrupted();
                }
            }
        }
    }

    /**
     * 在尝试的日志与追踪上下文中按声明顺序执行拦截器，进入处理器前再检查停止信号。
     *
     * @param handler      本地处理器，缺失时终结本片
     * @param interceptors 执行拦截器
     * @param activeLogs   当前线程的采集入口
     * @throws Exception 处理器缺失或调用链执行失败
     */
    private void invoke(@Nullable WindJobHandler handler, List<WindJobExecutionInterceptor> interceptors,
                        ThreadLocal<AttemptLogBuffer> activeLogs) throws Exception {
        if (handler == null) {
            throw new WindJobNonRetryableException("本进程没有对应的处理器");
        }
        WindJobContext context = WindJobContext.builder(task.jobCode())
                .runId(task.attemptId().runId())
                .scheduledAt(task.scheduledAt())
                .shard(task.shard())
                .parameters(task.parameters())
                .stopSignal(() -> shutdown || directive != AttemptDirective.CONTINUE)
                .build();
        WindJobExecutionInterceptor.Chain chain = wrapChain(() -> {
            if (!context.isStopRequested()) {
                handler.execute(context);
            }
        });
        for (WindJobExecutionInterceptor interceptor : interceptors.reversed()) {
            WindJobExecutionInterceptor.Chain next = chain;
            chain = wrapChain(() -> interceptor.intercept(context, next));
        }
        WindJobExecutionInterceptor tracing = new TraceLogInterceptor(activeLogs, logs, namespace, appCode, task.traceId());
        tracing.intercept(context, chain);
    }

    private WindJobExecutionInterceptor.Chain wrapChain(ThrowingAction action) {
        return new WindJobExecutionInterceptor.Chain() {
            @Override
            public void proceed() throws Exception {
                action.run();
            }

            @Override
            public String namespace() {
                return namespace;
            }

            @Override
            public String appCode() {
                return appCode;
            }

            @Override
            public ShardAttemptId attemptId() {
                return task.attemptId();
            }

            @Override
            public String traceId() {
                return task.traceId();
            }
        };
    }

    /**
     * 摘要单独为根因和关键栈帧留出空间。堆栈逐行写入有界日志，避免先生成整份堆栈字符串。
     *
     * @param failure 处理器或拦截器抛出的异常
     * @return 长度受限的尝试错误摘要
     */
    private String archive(Throwable failure) {
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable root = failure;
        for (Throwable cause = failure; cause != null && seen.add(cause); cause = cause.getCause()) {
            root = cause;
            String prefix = cause == failure ? "" : "Caused by: ";
            logs.append(prefix + describe(cause));
            for (StackTraceElement frame : cause.getStackTrace()) {
                logs.append("\tat " + frame);
            }
        }
        StringBuilder summary = new StringBuilder(describe(failure));
        if (failure != root) {
            summary.append(" | Root Cause: ").append(describe(root));
        }
        for (StackTraceElement frame : root.getStackTrace()) {
            summary.append(" at ").append(frame);
            if (summary.length() >= MAX_ERROR_LENGTH) {
                break;
            }
        }
        return summary.substring(0, Math.min(summary.length(), MAX_ERROR_LENGTH));
    }

    private static String describe(Throwable failure) {
        String message = failure.getMessage();
        if (message == null) {
            return failure.getClass().getName();
        }
        return failure.getClass().getName() + ": " + message.substring(0, Math.min(message.length(), MAX_MESSAGE_LENGTH));
    }

    /**
     * 停机排空到期后中断在途业务。已生成的结果只能重放，禁止用主动归还覆盖真实结果。
     *
     * @return 待提交的原结果或主动归还，代次已失效时为空
     */
    synchronized @Nullable WorkerCompleteRequest returnLease() {
        shutdown = true;
        cancelDeadline();
        interruptOwner();
        if (completion != null) {
            return completion;
        }
        return finish(AttemptStatus.WORKER_SHUTDOWN, false, null);
    }

    /**
     * 原子封存回报及尾批日志，已接收的停止原因优先于业务返回值。
     *
     * @param result       业务执行结果或停机归还
     * @param retryable    本次失败是否可重试
     * @param errorMessage 失败摘要
     * @return 首次封存的回报，失效或已经封存时为空
     */
    private synchronized @Nullable WorkerCompleteRequest finish(AttemptStatus result, boolean retryable,
                                                               @Nullable String errorMessage) {
        cancelDeadline();
        if (completion != null || directive == AttemptDirective.FENCED) {
            return null;
        }
        if (directive == AttemptDirective.TIMEOUT) {
            result = AttemptStatus.TIMED_OUT;
            retryable = true;
        } else if (directive == AttemptDirective.CANCEL) {
            result = AttemptStatus.CANCELLED;
            retryable = false;
        }
        completion = new WorkerCompleteRequest(namespace, appCode, workerId, attemptId(), result,
                retryable, errorMessage, logs.drain());
        return completion;
    }

    @FunctionalInterface
    private interface ThrowingAction {
        void run() throws Exception;
    }
}
