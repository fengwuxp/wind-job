package com.wind.job.server.service;

import com.wind.job.core.protocol.ProtocolPreconditions;
import com.wind.job.core.protocol.WindProtocolException;
import com.wind.job.core.protocol.WorkerPollRequest;
import com.wind.job.core.protocol.WorkerPollResponse;
import com.wind.job.core.protocol.enums.ProtocolErrorCode;
import com.wind.job.server.clock.WindAuthoritativeClock;
import com.wind.job.server.domain.AppScope;
import com.wind.job.server.observability.ServerMetrics;
import com.wind.job.server.store.ShardRepository;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * 单副本的异步长轮询。监视器只保护请求登记和派发，事务与响应回调均在锁外执行。
 * 等待桶按 {@code (namespace, appCode)} 二级坐标隔离，每个请求至多有一次领取在途。
 */
@NullMarked
public final class WindJobLongPollBroker implements AutoCloseable {

    private static final WorkerPollResponse EMPTY = new WorkerPollResponse(List.of());
    private static final int MAX_POLLS = 10_000;
    private static final int MAX_CONCURRENT_CLAIMS = 8;

    private final ShardRepository shards;
    private final WindAuthoritativeClock clock;
    private final ServerMetrics metrics;
    private final long maxWaitMillis;
    private final ExecutorService claims = Executors.newVirtualThreadPerTaskExecutor();
    private final Semaphore slots = new Semaphore(MAX_CONCURRENT_CLAIMS);
    private final ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(1,
            Thread.ofPlatform().daemon().name("wind-job-poll-timeout").factory());
    private final Map<AppScope, Set<PendingPoll>> byScope = new HashMap<>();
    private final LinkedHashSet<PendingPoll> ready = new LinkedHashSet<>();
    private int count;
    private boolean closed;

    WindJobLongPollBroker(ShardRepository shards, WindAuthoritativeClock clock, SchedulerSettings settings) {
        this(shards, clock, settings, new ServerMetrics(clock));
    }

    WindJobLongPollBroker(ShardRepository shards, WindAuthoritativeClock clock, SchedulerSettings settings,
                          ServerMetrics metrics) {
        this.shards = shards;
        this.clock = clock;
        this.metrics = metrics;
        this.maxWaitMillis = settings.maxPollWait().toMillis();
        timer.setRemoveOnCancelPolicy(true);
    }

    /**
     * 首次入队按并发上限异步领取，未命中时按请求上限挂起等待。取消返回的 Future 会摘除等待项。
     *
     * @param request 进程标识、空闲槽位与最长等待时间
     * @param leases  当前副本的租约事务入口
     * @return 领取结果，超时或关停为空列表，挂起总数超限以 SERVER_BUSY 异常完成
     */
    public synchronized CompletableFuture<WorkerPollResponse> holdOrClaim(WorkerPollRequest request,
                                                                         ShardLeaseCoordinator leases) {
        if (closed) {
            return CompletableFuture.completedFuture(EMPTY);
        }
        if (count >= MAX_POLLS) {
            metrics.recordHttpRejected(ServerMetrics.RejectReason.SERVER_BUSY);
            return CompletableFuture.failedFuture(new WindProtocolException(ProtocolErrorCode.SERVER_BUSY, "领取请求过多"));
        }
        AppScope scope = AppScope.of(request.namespace(), request.appCode());
        long wait = Math.min(request.waitMillis(), maxWaitMillis);
        PendingPoll poll = new PendingPoll(scope, request, leases, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(wait));
        byScope.computeIfAbsent(scope, key -> new HashSet<>()).add(poll);
        count++;
        poll.result.whenComplete((response, error) -> remove(poll));
        ready.add(poll);
        dispatch();
        return poll.result;
    }

    /**
     * 在本地事务提交后只唤醒同一命名空间与应用内支持该处理器的进程。
     *
     * @param namespace   所属命名空间
     * @param appCode     有可领取分片的应用
     * @param handlerName 对应的处理器名
     */
    public void notifyReady(String namespace, String appCode, String handlerName) {
        wake(new AppScope(namespace, appCode), Set.of(handlerName));
    }

    public void notifyReady(String appCode, String handlerName) {
        notifyReady(ProtocolPreconditions.DEFAULT_NAMESPACE, appCode, handlerName);
    }

    /**
     * 一批孤儿租约被收回时按命名空间与应用唤醒，不额外查询每片的处理器。
     *
     * @param namespace 发生回收的命名空间
     * @param appCode   发生回收的应用
     */
    public void notifyAppReady(String namespace, String appCode) {
        wake(new AppScope(namespace, appCode), Set.of());
    }

    public void notifyAppReady(String appCode) {
        notifyAppReady(ProtocolPreconditions.DEFAULT_NAMESPACE, appCode);
    }

    /**
     * 由本副本唯一的周期任务调用。只对确有等待者的作用域执行一次合并查询。
     */
    public void probeClusterReadiness() {
        Set<AppScope> scopes = new HashSet<>();
        synchronized (this) {
            if (closed) {
                return;
            }
            byScope.forEach((scope, polls) -> {
                if (polls.stream().anyMatch(poll -> poll.parked)) {
                    scopes.add(scope);
                }
            });
        }
        if (!scopes.isEmpty()) {
            shards.readyHandlers(scopes, clock.now()).forEach(this::wake);
        }
    }

    /**
     * 返回当前挂起数，排除尚在排队或执行领取事务的请求。
     *
     * @return 当前副本的等待项数量
     */
    public synchronized int pendingCount() {
        return (int) byScope.values().stream().flatMap(Set::stream).filter(poll -> poll.parked).count();
    }

    /**
     * 合并同一等待者在挂起与领取期间收到的就绪通知。已在待派发队列中的请求无需重复入队。
     *
     * @param scope    就绪的命名空间与应用坐标
     * @param handlers 已就绪的处理器集合，空集表示按作用域唤醒
     */
    private synchronized void wake(AppScope scope, Set<String> handlers) {
        if (closed) {
            return;
        }
        for (PendingPoll poll : byScope.getOrDefault(scope, Set.of())) {
            Set<String> supported = poll.handlers;
            if (supported != null && !handlers.isEmpty() && Collections.disjoint(handlers, supported)) {
                continue;
            }
            // 事务启动后到查空返回之间的提交也要保留，避免丢失唤醒或并发领取两次。
            if (poll.claiming) {
                poll.retry = true;
            } else if (poll.parked) {
                poll.parked = false;
                ready.add(poll);
            }
        }
        dispatch();
    }

    /**
     * 同一等待项的重复通知合并。超过瞬时领取并发的请求按入队顺序依次领取。
     */
    private void dispatch() {
        while (!closed && !ready.isEmpty() && slots.tryAcquire()) {
            PendingPoll poll = ready.removeFirst();
            poll.parked = false;
            poll.claiming = true;
            claims.execute(() -> claim(poll));
        }
    }

    /**
     * 在虚拟线程执行一次领取，无论命中、挂起还是事务失败均归还并发许可。
     *
     * @param poll 已获得领取许可的请求
     */
    private void claim(PendingPoll poll) {
        try {
            if (poll.result.isDone()) {
                return;
            }
            WorkerPollResponse response = poll.leases.tryClaim(poll.request, handlers -> poll.handlers = handlers);
            if (!response.tasks().isEmpty() || !park(poll)) {
                poll.result.complete(response);
            }
        } catch (Throwable failure) {
            poll.result.completeExceptionally(failure);
            if (failure instanceof Error error) {
                throw error;
            }
        } finally {
            synchronized (this) {
                poll.claiming = false;
                slots.release();
                dispatch();
            }
        }
    }

    /**
     * 只在首次查空后安装定时任务。再次查空沿用原截止点，不因多次通知扩大等待窗口。
     *
     * @param poll 已结束领取事务的请求
     * @return 是否仍在等待或排队重试
     */
    private synchronized boolean park(PendingPoll poll) {
        long remaining = poll.deadline - System.nanoTime();
        if (closed || remaining <= 0 || poll.result.isDone()) {
            return false;
        }
        poll.claiming = false;
        if (poll.retry) {
            poll.retry = false;
            ready.add(poll);
            return true;
        }
        poll.parked = true;
        if (poll.timeout == null) {
            poll.timeout = timer.schedule(() -> expire(poll), remaining, TimeUnit.NANOSECONDS);
        }
        return true;
    }

    /**
     * 只对仍在挂起等待的请求返回空列表，排队或正在领取的请求由事务返回后判断截止时间。
     *
     * @param poll 到达单调截止时间的请求
     */
    private void expire(PendingPoll poll) {
        synchronized (this) {
            if (!poll.parked) {
                return;
            }
            remove(poll);
        }
        poll.result.complete(EMPTY);
    }

    private synchronized void remove(PendingPoll poll) {
        Set<PendingPoll> polls = byScope.get(poll.scope);
        if (polls == null || !polls.remove(poll)) {
            return;
        }
        count--;
        if (polls.isEmpty()) {
            byScope.remove(poll.scope);
        }
        ready.remove(poll);
        if (poll.timeout != null) {
            poll.timeout.cancel(false);
        }
    }

    /**
     * 先正常结清挂起项，再排空已开始的短事务，防止正在授予的租约丢失。
     */
    @Override
    public void close() {
        List<PendingPoll> waiting = new ArrayList<>();
        synchronized (this) {
            closed = true;
            ready.clear();
            byScope.values().forEach(polls -> polls.stream().filter(poll -> !poll.claiming).forEach(waiting::add));
        }
        waiting.forEach(poll -> poll.result.complete(EMPTY));
        claims.close();
        timer.close();
    }

    /**
     * 按请求身份独立登记。处理器快照从领取事务内锁定的节点获得，先于候选查询发布。
     */
    private static final class PendingPoll {

        private final AppScope scope;
        private final WorkerPollRequest request;
        private final ShardLeaseCoordinator leases;
        private final long deadline;
        private final CompletableFuture<WorkerPollResponse> result = new CompletableFuture<>();
        private volatile @Nullable Set<String> handlers;
        private boolean claiming;
        private boolean parked;
        private boolean retry;
        private @Nullable ScheduledFuture<?> timeout;

        private PendingPoll(AppScope scope, WorkerPollRequest request, ShardLeaseCoordinator leases, long deadline) {
            this.scope = scope;
            this.request = request;
            this.leases = leases;
            this.deadline = deadline;
        }
    }
}
