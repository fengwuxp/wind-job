package com.wind.tianshu.server.service;

import com.wind.tianshu.protocol.CompleteRequest;
import com.wind.tianshu.protocol.HeartbeatRequest;
import com.wind.tianshu.protocol.HeartbeatResponse;
import com.wind.tianshu.protocol.PollRequest;
import com.wind.tianshu.protocol.ShardAssignment;
import com.wind.tianshu.protocol.ShardRef;
import com.wind.tianshu.server.domain.Attempt;
import com.wind.tianshu.server.domain.JobKey;
import com.wind.tianshu.server.domain.Shard;
import com.wind.tianshu.server.domain.WorkerInstance;
import com.wind.tianshu.server.domain.enums.AttemptOutcome;
import com.wind.tianshu.server.store.ShardRepository;
import com.wind.tianshu.server.store.ShardRepository.ClaimCandidate;
import com.wind.tianshu.server.store.Store;
import org.jspecify.annotations.NullMarked;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Worker 协议的用例：领取、心跳与回报。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public final class WorkerService {

    private static final Pattern WORKER_ID = Pattern.compile("[A-Za-z0-9._:@-]{1,160}");

    private static final String NOT_DELIVERED = "Worker 未收到领取响应，分片已收回";

    private final Store store;

    private final RunOperations operations;

    private final Clock clock;

    private final SchedulerSettings settings;

    public WorkerService(Store store, Clock clock, SchedulerSettings settings) {
        this.store = store;
        this.operations = new RunOperations(store);
        this.clock = clock;
        this.settings = settings;
    }

    /**
     * 长轮询领取：有可领取分片时立即返回；否则按检查间隔重试，直到等待时长用完。
     *
     * @param request 领取请求
     * @return 领取到的分片，可能为空
     * @throws InterruptedException 等待期间线程被中断
     */
    public List<ShardAssignment> poll(PollRequest request) throws InterruptedException {
        validate(request.app(), request.workerId(), request.handlers());
        Duration wait = Duration.ofMillis(request.waitMillis());
        if (wait.compareTo(settings.maxPollWait()) > 0) {
            wait = settings.maxPollWait();
        }
        Instant waitUntil = clock.instant().plus(wait);
        while (true) {
            List<ShardAssignment> claimed = claim(request);
            if (!claimed.isEmpty() || !clock.instant().plus(settings.pollCheckInterval()).isBefore(waitUntil)) {
                return claimed;
            }
            Thread.sleep(settings.pollCheckInterval());
        }
    }

    /**
     * 处理心跳：记录 Worker、续租上报的执行、下发取消，并收回已分配但 Worker 没有收到的分片。
     *
     * @param request 心跳
     * @return 需要停止的执行
     */
    public HeartbeatResponse heartbeat(HeartbeatRequest request) {
        validate(request.app(), request.workerId(), request.handlers());
        Instant now = clock.instant();
        return Objects.requireNonNull(store.tx().execute(status -> reconcile(request, now)));
    }

    /**
     * 回报执行结果。
     *
     * @param request 回报
     * @return 被接受时为 {@code true}；执行已不再持有分片（过期回报）时为 {@code false}
     */
    public boolean complete(CompleteRequest request) {
        ShardRef ref = request.shard();
        AttemptOutcome outcome = switch (request.outcome()) {
            case SUCCEEDED -> AttemptOutcome.SUCCEEDED;
            case FAILED -> AttemptOutcome.FAILED;
            case CANCELLED -> AttemptOutcome.CANCELLED;
        };
        Instant now = clock.instant();
        return Boolean.TRUE.equals(store.tx().execute(status -> operations.settle(ref.runId(), ref.shardIndex(),
                shard -> shard.isHeldBy(request.workerId(), ref.attemptNo()), outcome, request.retryable(),
                request.error(), now)));
    }

    private List<ShardAssignment> claim(PollRequest request) {
        Instant now = clock.instant();
        return Objects.requireNonNull(store.tx().execute(status -> {
            int claimable = store.shards().countClaimable(request.app(), request.handlers(), now);
            if (claimable == 0) {
                return List.of();
            }
            int limit = Math.min(request.maxShards(), fairShare(request, claimable, now));
            List<ClaimCandidate> candidates = store.shards().findClaimable(request.app(), request.handlers(), now,
                    limit);
            List<ShardRepository.Change> changes = candidates.stream()
                    .map(candidate -> new ShardRepository.Change(candidate.shard(), candidate.shard()
                            .claim(request.workerId(), now, settings.lease(), candidate.config().timeout())))
                    .toList();
            List<Boolean> results = store.shards().updateAll(changes);
            List<ShardAssignment> assignments = new ArrayList<>();
            List<Attempt> attempts = new ArrayList<>();
            for (int i = 0; i < changes.size(); i++) {
                if (!results.get(i)) {
                    // 并发领取时被其他 Worker 抢先。
                    continue;
                }
                Shard claimed = changes.get(i).next();
                ClaimCandidate candidate = candidates.get(i);
                attempts.add(new Attempt(claimed.runId(), claimed.shardIndex(), claimed.attemptNo(),
                        request.workerId(), now, null, null, null));
                assignments.add(new ShardAssignment(claimed.runId(), claimed.shardIndex(), claimed.attemptNo(),
                        claimed.jobKey().name(), claimed.handler(), candidate.config().shardingTotal(),
                        claimed.parameter(), candidate.config().jobParameter(), candidate.scheduledTime(),
                        claimed.deadline()));
            }
            store.attempts().insertAll(attempts);
            return assignments;
        }));
    }

    /**
     * 本次领取的均衡上限：把待领取与运行中的分片平均分给活跃 Worker，再扣除该 Worker 已持有的数量。
     * 至少为 1，保证其他 Worker 没有空闲槽位时分片也不会一直等待。
     */
    private int fairShare(PollRequest request, int claimable, Instant now) {
        ShardRepository.RunningStats running = store.shards().runningStats(request.app(), request.handlers(),
                request.workerId());
        int activeWorkers = Math.max(1,
                store.workers().countActive(request.app(), now.minus(settings.activeWorkerWindow())));
        int share = Math.ceilDiv(claimable + running.total(), activeWorkers) - running.heldByWorker();
        return Math.max(1, share);
    }

    private HeartbeatResponse reconcile(HeartbeatRequest request, Instant now) {
        store.workers().save(new WorkerInstance(request.app(), request.workerId(), request.handlers(),
                request.capacity(), now));
        Map<String, ShardRef> reported = new HashMap<>();
        request.running().forEach(ref -> reported.put(key(ref.runId(), ref.shardIndex()), ref));

        List<Shard> held = store.shards().findRunningByWorker(request.workerId());
        Set<String> cancelRequested = store.runs().findCancelRequested(held.stream().map(Shard::runId)
                .distinct().toList());
        Instant claimGraceStart = now.minus(settings.heartbeatInterval());
        List<ShardRef> cancel = new ArrayList<>();
        List<ShardRepository.Change> renewals = new ArrayList<>();
        List<Shard> undelivered = new ArrayList<>();
        for (Shard shard : held) {
            ShardRef ref = reported.remove(key(shard.runId(), shard.shardIndex()));
            if (ref == null || ref.attemptNo() != shard.attemptNo()) {
                if (ref != null) {
                    cancel.add(ref);
                }
                if (Objects.requireNonNull(shard.claimedAt()).isBefore(claimGraceStart)) {
                    undelivered.add(shard);
                }
                continue;
            }
            if (shard.isPastDeadline(now)) {
                // 超时的执行不再续租：Worker 若不响应取消，租约到期后按结果未知处理。
                cancel.add(ref);
                continue;
            }
            if (cancelRequested.contains(shard.runId())) {
                cancel.add(ref);
            }
            renewals.add(new ShardRepository.Change(shard, shard.renew(now.plus(settings.lease()))));
        }
        // 剩下的上报不属于该 Worker 持有的任何执行：分片已被收回、结束或重新分配。
        cancel.addAll(reported.values());
        store.shards().updateAll(renewals);
        unclaim(undelivered, now);
        return new HeartbeatResponse(cancel);
    }

    private void unclaim(List<Shard> undelivered, Instant now) {
        List<ShardRepository.Change> changes = undelivered.stream()
                .map(shard -> new ShardRepository.Change(shard, shard.unclaim(now)))
                .toList();
        List<Boolean> results = store.shards().updateAll(changes);
        for (int i = 0; i < changes.size(); i++) {
            if (results.get(i)) {
                Shard shard = changes.get(i).expected();
                store.attempts().finish(shard.runId(), shard.shardIndex(), shard.attemptNo(), AttemptOutcome.LOST,
                        NOT_DELIVERED, now);
            }
        }
    }

    private static void validate(String app, String workerId, Set<String> handlers) {
        JobKey.requireIdentifier(app, "app");
        if (!WORKER_ID.matcher(workerId).matches()) {
            throw new IllegalArgumentException("workerId 只能包含字母、数字与 ._:@-，长度 1-160：" + workerId);
        }
        if (handlers.isEmpty()) {
            throw new IllegalArgumentException("handlers 不能为空");
        }
        handlers.forEach(handler -> JobKey.requireIdentifier(handler, "handler"));
    }

    private static String key(String runId, int shardIndex) {
        return runId + "#" + shardIndex;
    }
}
