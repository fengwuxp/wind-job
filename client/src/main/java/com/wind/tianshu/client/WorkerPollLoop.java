package com.wind.tianshu.client;

import com.wind.tianshu.core.WindJobHandler;
import com.wind.tianshu.core.protocol.ShardExecutionTask;
import com.wind.tianshu.core.protocol.WindProtocolException;
import com.wind.tianshu.core.protocol.WorkerCompleteRequest;
import com.wind.tianshu.core.protocol.WorkerPollRequest;
import com.wind.tianshu.core.protocol.WorkerRegisterRequest;
import com.wind.tianshu.core.protocol.enums.ProtocolErrorCode;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * 串行拉取并异步派发业务分片。从拉取前预留到终态回报结束，每个任务独占一个槽位。
 * 关闭只等待本 Worker 占用的槽位，不要求外部注入的线程池整体退出。
 */
@NullMarked
final class WorkerPollLoop {

    private static final Logger LOG = LoggerFactory.getLogger(WorkerPollLoop.class);

    private final WindWorkerTransport transport;
    private final WorkerRegisterRequest registration;
    private final WorkerHeartbeatSession session;
    private final long waitMillis;
    private final Semaphore slots;
    private final ExecutorService executor;
    private final ExecutorService poller = Executors.newSingleThreadExecutor(Thread.ofVirtual().name("tianshu-poll").factory());
    private final Map<String, WindJobHandler> handlers;
    private final List<WindJobExecutionInterceptor> interceptors;
    private final ThreadLocal<AttemptLogBuffer> activeLogs;
    private volatile boolean stopping;

    WorkerPollLoop(WindWorkerTransport transport, WorkerRegisterRequest registration, WorkerHeartbeatSession session,
                   Duration pollWait, ExecutorService executor, Map<String, WindJobHandler> handlers,
                   List<WindJobExecutionInterceptor> interceptors, ThreadLocal<AttemptLogBuffer> activeLogs) {
        this.transport = transport;
        this.registration = registration;
        this.session = session;
        this.waitMillis = pollWait.toMillis();
        this.executor = executor;
        this.handlers = Map.copyOf(handlers);
        this.interceptors = List.copyOf(interceptors);
        this.activeLogs = activeLogs;
        this.slots = new Semaphore(registration.capacity());
    }

    void start() {
        poller.execute(this::pollLoop);
    }

    /**
     * 每轮只申请空闲槽位。未收到租约、领取被拒绝或中断时，释放尚未移交给业务线程的名额。
     */
    private void pollLoop() {
        while (!stopping) {
            int reserved = 0;
            try {
                slots.acquire();
                reserved = 1 + slots.drainPermits();
                long generation = session.awaitRegistration();
                WorkerPollRequest request = new WorkerPollRequest(registration.appCode(), registration.workerId(),
                        reserved, waitMillis);
                List<ShardExecutionTask> tasks;
                try {
                    tasks = transport.poll(request).tasks();
                } catch (WindProtocolException ex) {
                    if (ex.getProtocolErrorCode() != ProtocolErrorCode.WORKER_UNREGISTERED) {
                        throw ex;
                    }
                    session.unregistered(generation);
                    continue;
                }
                if (tasks.size() > reserved) {
                    throw new IOException("服务端授予的分片数超过本轮申请容量");
                }
                for (ShardExecutionTask task : tasks) {
                    if (dispatch(task)) {
                        reserved--;
                    }
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                return;
            } catch (IOException | RuntimeException ex) {
                if (!stopping) {
                    LOG.warn("领取失败，workerId={}", registration.workerId(), ex);
                    try {
                        Thread.sleep(250);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            } finally {
                slots.release(reserved);
            }
        }
    }

    /**
     * 只有执行器接受任务才转交槽位释放责任。停机和拒绝派发时主动归还已取得的租约。
     *
     * @param task 领取结果
     * @return 是否由业务线程接管槽位
     */
    private boolean dispatch(ShardExecutionTask task) {
        ShardExecution execution = session.track(task);
        if (execution == null) {
            return false;
        }
        if (stopping) {
            session.finish(execution, execution.returnLease());
            return false;
        }
        try {
            executor.execute(() -> run(execution, handlers.get(task.handlerName())));
            return true;
        } catch (RuntimeException ex) {
            session.finish(execution, execution.returnLease());
            throw ex;
        }
    }

    /**
     * 回报成功或重试结束后释放槽位。虚拟机错误也须先尽力提交已封存的失败状态。
     *
     * @param execution 已被本地会话跟踪的租约
     * @param handler 当前进程登记的处理器，未登记时交由执行边界判为不可重试
     */
    private void run(ShardExecution execution, @Nullable WindJobHandler handler) {
        try {
            WorkerCompleteRequest result;
            try {
                result = execution.execute(handler, interceptors, activeLogs);
            } catch (VirtualMachineError fatal) {
                session.finish(execution, execution.returnLease());
                throw fatal;
            }
            session.finish(execution, result);
        } finally {
            slots.release();
        }
    }

    /**
     * 中断长轮询，保留业务线程和心跳直到排空或超时。
     *
     * @param timeout 最长排空时间
     */
    void stop(Duration timeout) {
        stopping = true;
        poller.shutdownNow();
        try {
            slots.tryAcquire(registration.capacity(), timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }
}
