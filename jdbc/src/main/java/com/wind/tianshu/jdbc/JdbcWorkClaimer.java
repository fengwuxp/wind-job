package com.wind.tianshu.jdbc;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Shard;
import com.wind.tianshu.spi.model.ClaimReceipt;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ExecutionAssignment;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import com.wind.tianshu.support.ExecutionInputLimits;
import com.wind.tianshu.support.ExecutionTransitions;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static com.wind.tianshu.jdbc.JdbcStoreDatabase.required;
import static com.wind.tianshu.jdbc.JdbcValueCodec.compositeKey;
import static com.wind.tianshu.jdbc.JdbcValueCodec.identity;

/**
 * 在调用方的一个事务内完成工作领取。共享库先按固定顺序锁定任务，再取时复核。
 * 首次领取可以按容量和预算少发，原请求重放只能返回完整的原授权或明确失败。
 * 工作快照在事务内复用，分片响应不再按工作标识二次查库。
 *
 * @author wuxp
 * @since 2026-12-22
 */
@NullMarked
final class JdbcWorkClaimer {

    private static final int CLAIM_PAGE_SIZE = 128;

    /** JDBC 适配使用标准 UUID 文本生成尝试标识。 */
    private static final int ATTEMPT_ID_BYTES = 36;

    private final JdbcStoreDatabase database;

    private final JdbcRunRepository runs;

    private final JdbcExecutionRepository executions;

    private final JdbcWorkerRepository workers;

    private final JdbcRequestReceiptRepository receipts;

    JdbcWorkClaimer(JdbcStoreDatabase database, JdbcRunRepository runs, JdbcExecutionRepository executions,
                    JdbcWorkerRepository workers, JdbcRequestReceiptRepository receipts) {
        this.database = database;
        this.runs = runs;
        this.executions = executions;
        this.workers = workers;
        this.receipts = receipts;
    }

    List<ExecutionAssignment> claim(ClaimWorkRequest request, Duration leaseDuration) {
        return claimBatch(request, leaseDuration, false).assignments();
    }

    List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request, Duration leaseDuration) {
        return claimBatch(request, leaseDuration, true).shardAssignments();
    }

    private Batch claimBatch(ClaimWorkRequest request, Duration leaseDuration, boolean shards) {
        identity(request.application());
        identity(request.workerId(), 512);
        identity(request.requestId());
        request.handlerKeys().forEach(JdbcValueCodec::identity);
        request.handlerCapabilities().values().forEach(capability -> identity(capability.contractId()));
        requireState(shards || !request.startGated(), "旧工作协议不支持开始许可");
        String requestKey = compositeKey(request.application(), request.workerId(), request.requestId());
        ClaimReceipt previous = receipts.find("claim", requestKey, ClaimReceipt.class);
        if (previous != null) {
            previous.validateRequest(request, shards);
        }
        List<String> selectedWorks = prepareClaim(request, shards, requestKey, previous);
        Instant now = database.now();
        if (previous != null) {
            return replay(previous, now);
        }
        requirePositive(leaseDuration);
        return grant(request, leaseDuration, shards, requestKey, selectedWorks, now);
    }

    private Batch replay(ClaimReceipt previous, Instant now) {
        ClaimWorkRequest request = previous.request();
        List<ShardExecutionAssignment> responses = new ArrayList<>();
        int remainingBytes = ExecutionInputLimits.MAX_ASSIGNMENT_TEXT_BYTES;
        for (ExecutionAssignment assignment : previous.assignments()) {
            ExecutionAttempt attempt = executions.findAttemptForReplay(assignment);
            JobWorkItem work = executions.findWork(assignment.context().workItemId());
            if (attempt == null || work == null) {
                throw new SchedulerException(SchedulerError.EXECUTION_EXPIRED, "原领取批次的授权已失效");
            }
            JobRun run = required(runs.find(work.runId()));
            previous.validateReplay(assignment, run, work, attempt, now);
            requireState(!runs.hasBlockingExecution(run, now), "同任务还有未收尾运行、授权或旧协议风险");
            requireState(supportsBinding(run, work, request), "原领取绑定与运行能力不兼容");
            if (previous.shards()) {
                var response = assignment.forShard(required(work.shard()), now, request.handlerCapabilities().get(assignment.handlerKey()));
                remainingBytes -= ExecutionInputLimits.assignmentTextBytes(response);
                requireState(remainingBytes >= 0, "原领取批次超过当前资源预算，等待原授权回收");
                responses.add(response);
            }
        }
        return new Batch(previous.assignments(), List.copyOf(responses));
    }

    private Batch grant(ClaimWorkRequest request, Duration leaseDuration, boolean shards, String requestKey,
                        @Nullable List<String> selectedWorks, Instant now) {
        List<ShardExecutionAssignment> responses = new ArrayList<>();
        List<ExecutionAssignment> assignments = new ArrayList<>();
        int remainingBytes = ExecutionInputLimits.MAX_ASSIGNMENT_TEXT_BYTES;
        JobWorkItem afterWork = null;
        claimScan:
        while (true) {
            Iterator<JobWorkItem> candidates;
            Map<String, JobRun> embeddedRuns = null;
            if (selectedWorks == null) {
                List<JobWorkItem> page = executions.queryReadyWork(request.application(), now, afterWork, CLAIM_PAGE_SIZE);
                if (page.isEmpty()) {
                    break;
                }
                embeddedRuns = runs.candidateRuns(page);
                candidates = page.iterator();
            } else {
                candidates = selectedWorks.stream().map(id -> required(executions.findWork(id))).iterator();
            }
            if (!candidates.hasNext()) {
                break;
            }
            while (assignments.size() < request.capacity() && candidates.hasNext()) {
                JobWorkItem work = candidates.next();
                afterWork = work;
                if (work.state() != JobWorkItemState.READY || work.availableAt().isAfter(now)) {
                    continue;
                }
                // 内嵌模式候选与授权同处串行事务。共享模式在锁后逐项重读，不能以预选结果授权。
                JobRun run = embeddedRuns == null ? required(runs.find(work.runId())) : embeddedRuns.get(work.runId());
                if (run == null) {
                    continue;
                }
                boolean applicationMatches = run.jobKey().application().equals(request.application());
                boolean handlerMatches = request.handlerKeys().contains(run.handlerKey());
                if (!applicationMatches || !handlerMatches || ExecutionTransitions.isStopped(run, now)) {
                    continue;
                }
                if (!supportsBinding(run, work, request)) {
                    continue;
                }
                ExecutionTransitions.validateWorkScope(run, work);
                Shard shard = work.shard();
                if ((shard != null) != shards) {
                    continue;
                }
                if (runs.hasBlockingExecution(run, now)) {
                    continue;
                }
                int attemptNumber = executions.countAttempts(work.workItemId()) + 1;
                if (executions.countBudgetedAttempts(work.workItemId()) >= run.executionPolicy().maxAttempts()) {
                    continue;
                }
                Instant deadline = now.plus(run.executionPolicy().attemptTimeout());
                Duration runTimeout = run.executionPolicy().runTimeout();
                if (runTimeout != null) {
                    deadline = earlier(deadline, run.acceptedAt().plus(runTimeout));
                }
                Instant expiresAt = earlier(now.plus(leaseDuration), deadline);
                ExecutionAttempt attempt = new ExecutionAttempt(UUID.randomUUID().toString(), work.workItemId(), attemptNumber, request.workerId(),
                        request.startGated() ? ExecutionAttemptState.GRANTED : ExecutionAttemptState.ACTIVE, now, expiresAt, deadline, null, null);
                ExecutionAssignment assignment = ExecutionAssignment.granted(run, work, attempt);
                if (shards) {
                    var proposed = assignment.forShard(required(shard), now, request.handlerCapabilities().get(run.handlerKey()));
                    int inputBytes = ExecutionInputLimits.assignmentTextBytes(proposed);
                    if (inputBytes > ExecutionInputLimits.MAX_ASSIGNMENT_TEXT_BYTES) {
                        ExecutionAttempt rejected = new ExecutionAttempt(attempt.attemptId(), work.workItemId(), attemptNumber, request.workerId(),
                                ExecutionAttemptState.REJECTED, now, expiresAt, deadline, now, "执行输入超过资源预算，未授予执行许可");
                        executions.insertAttempt(rejected);
                        JobWorkItemState state = JobWorkItemState.FAILED;
                        if (work.unresolvedExecution()) {
                            state = JobWorkItemState.UNKNOWN;
                        }
                        executions.updateWork(work, state, null, work.unresolvedExecution(), work.availableAt());
                        continue;
                    }
                    if (inputBytes > remainingBytes) {
                        break claimScan;
                    }
                    remainingBytes -= inputBytes;
                    responses.add(proposed);
                }
                executions.insertAttempt(attempt);
                executions.updateWork(work, JobWorkItemState.CLAIMED, attempt.attemptId(), work.unresolvedExecution(), work.availableAt());
                assignments.add(assignment);
            }
            if (selectedWorks != null || assignments.size() == request.capacity()) {
                break;
            }
        }
        if (assignments.isEmpty()) {
            return new Batch(List.of(), List.of());
        }
        ClaimReceipt receipt = new ClaimReceipt(request, assignments, shards);
        receipts.insert("claim", requestKey, "", 0, receipt);
        return new Batch(receipt.assignments(), List.copyOf(responses));
    }

    /** 共享模式先锁齐原回执或本批候选涉及的任务，嵌入模式已有串行事务。 */
    private @Nullable List<String> prepareClaim(ClaimWorkRequest request, boolean shards, String requestKey, @Nullable ClaimReceipt previous) {
        if (!database.shared()) {
            return null;
        }
        Set<JobKey> jobs = new LinkedHashSet<>();
        List<String> selected;
        if (previous != null) {
            for (ExecutionAssignment assignment : previous.assignments()) {
                jobs.add(assignment.context().jobKey());
            }
            selected = List.of();
        } else {
            selected = selectCandidates(request, shards, jobs);
        }
        jobs.stream().sorted(Comparator.comparing(JobKey::application).thenComparing(JobKey::name)).forEach(database::lockJob);
        // 新出现的回执可能属于另一组任务。只重放本次已经锁齐的原回执，不能在当前事务临时扩锁。
        if (previous == null && receipts.find("claim", requestKey, ClaimReceipt.class) != null) {
            throw new JdbcStoreDatabase.RetryTransaction();
        }
        return selected;
    }

    /** 预选只控制锁范围，实际授权仍在锁后重读工作、运行、能力、预算和时间。 */
    private List<String> selectCandidates(ClaimWorkRequest request, boolean shards, Set<JobKey> jobs) {
        List<String> selected = new ArrayList<>();
        Instant candidateTime = database.candidateTime();
        JobWorkItem after = null;
        int available = request.capacity();
        int remainingBytes = ExecutionInputLimits.MAX_ASSIGNMENT_TEXT_BYTES;
        while (available > 0 && selected.size() < CLAIM_PAGE_SIZE) {
            List<JobWorkItem> page = executions.queryReadyWork(request.application(), candidateTime, after, CLAIM_PAGE_SIZE);
            if (page.isEmpty()) {
                break;
            }
            Map<String, JobRun> candidatesByRun = runs.candidateRuns(page);
            for (JobWorkItem work : page) {
                after = work;
                if (selected.size() == CLAIM_PAGE_SIZE) {
                    return selected;
                }
                JobRun run = candidatesByRun.get(work.runId());
                if (run == null) {
                    continue;
                }
                if (available == 0) {
                    // 只保留本页已选任务的后备片。并发夺走首片时可继续领取，不额外锁其它任务。
                    if (jobs.contains(run.jobKey())) {
                        selected.add(work.workItemId());
                    }
                    continue;
                }
                if ((work.shard() != null) != shards || !request.handlerKeys().contains(run.handlerKey())) {
                    continue;
                }
                if (ExecutionTransitions.isStopped(run, candidateTime) || !supportsBinding(run, work, request)) {
                    continue;
                }
                if (runs.hasBlockingExecution(run, candidateTime)) {
                    continue;
                }
                int bytes = 0;
                if (shards) {
                    bytes = ExecutionInputLimits.assignmentTextBytes(run, work, request.handlerCapabilities().get(run.handlerKey()), ATTEMPT_ID_BYTES);
                }
                if (bytes <= ExecutionInputLimits.MAX_ASSIGNMENT_TEXT_BYTES) {
                    if (bytes > remainingBytes) {
                        return selected;
                    }
                    remainingBytes -= bytes;
                    available--;
                }
                // 历史超限片需要锁后写入未发权的拒绝事实，不占本次可授予容量。
                jobs.add(run.jobKey());
                selected.add(work.workItemId());
            }
            if (page.size() < CLAIM_PAGE_SIZE) {
                break;
            }
        }
        return selected;
    }

    private boolean supportsBinding(JobRun run, JobWorkItem work, ClaimWorkRequest request) {
        HandlerCapability expected = run.handlerCapability();
        if (expected == null) {
            return run.executionPolicy().recoveryMode() == RecoveryMode.NONE && !work.unresolvedExecution() && request.handlerCapabilities().isEmpty();
        }
        HandlerCapability local = request.handlerCapabilities().get(run.handlerKey());
        if (local == null || !expected.permits(local)) {
            return false;
        }
        if (!local.supports(required(run.executionPolicy().recoveryMode()))) {
            return false;
        }
        return expected.equals(workers.findHandler(run.jobKey().application(), run.handlerKey()));
    }

    private static Instant earlier(Instant left, Instant right) {
        if (left.isBefore(right)) {
            return left;
        }
        return right;
    }

    private static void requireState(boolean condition, String message) {
        if (!condition) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, message);
        }
    }

    private static void requirePositive(Duration duration) {
        requireState(!duration.isNegative() && !duration.isZero(), "租约时长必须为正");
    }

    /** 持久化只使用原工作分配，固定分片的响应另带本次存储时间。 */
    private record Batch(List<ExecutionAssignment> assignments, List<ShardExecutionAssignment> shardAssignments) {
    }
}
