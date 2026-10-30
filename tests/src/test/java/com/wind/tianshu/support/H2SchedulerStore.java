package com.wind.tianshu.support;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.WorkItemResolutionAction;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.spi.model.WorkContext;
import com.wind.tianshu.support.ExecutionTransitions;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Shard;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.JobContext;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.spi.SchedulerStore;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.AcceptJobRunRequest;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ExecutionAssignment;
import com.wind.tianshu.spi.model.JobWorkInput;
import com.wind.tianshu.spi.model.LeaseRenewal;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * SchedulerStore 的测试适配器：事实、请求回执和处置依据全部写入 H2。
 * 通过数据库事务及单行锁串行模拟原子操作；JSON 表结构、全表读取和锁粒度不作为生产方案。
 * 可控时钟只模拟存储侧时间，测试不证明生产数据库方言、锁吞吐、认证或真实网络行为。
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public final class H2SchedulerStore implements SchedulerStore {

    private final JdbcTemplate jdbc;

    private final TransactionTemplate transaction;

    private final JsonMapper mapper;

    private final Clock clock;

    public H2SchedulerStore(JdbcTemplate jdbc, PlatformTransactionManager transactionManager, JsonMapper mapper, Clock clock) {
        this.jdbc = jdbc;
        this.transaction = new TransactionTemplate(transactionManager);
        this.mapper = mapper;
        this.clock = clock;
    }

    @Override
    public void declareHandler(String application, String handlerKey, HandlerCapability capability) {
        atomic(() -> {
            String capabilityKey = key(application, handlerKey);
            HandlerCapability previous = read("handler_capability", capabilityKey, HandlerCapability.class);
            if (previous == null) {
                insert("handler_capability", capabilityKey, capability);
            } else {
                requireSameRequest(previous, capability);
            }
            return true;
        });
    }

    @Override
    public JobDefinition createJob(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy, JobDefinitionState initialState) {
        return createJobInternal(key, handlerKey, parameters, executionPolicy, initialState, null);
    }

    @Override
    public JobDefinition createJob(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy, JobDefinitionState initialState, Sharding sharding) {
        return createJobInternal(key, handlerKey, parameters, executionPolicy, initialState, sharding);
    }

    private JobDefinition createJobInternal(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy, JobDefinitionState initialState, @Nullable Sharding sharding) {
        return atomic(() -> {
            requireState(initialState != JobDefinitionState.RETIRED, "不能直接创建退役定义");
            JobDefinition previous = findJob(key);
            if (previous != null) {
                boolean sameHandler = previous.handlerKey().equals(handlerKey);
                boolean sameParameters = previous.parameters().equals(parameters);
                boolean samePolicy = previous.executionPolicy().equals(executionPolicy);
                boolean sameState = previous.state() == initialState;
                if (!sameHandler || !sameParameters || !samePolicy || !sameState || !Objects.equals(previous.sharding(), sharding)) {
                    throw new SchedulerException(SchedulerError.REQUEST_CONFLICT, "任务身份已存在且定义内容不同");
                }
                return previous;
            }
            HandlerCapability capability = read("handler_capability", key(key.application(), handlerKey), HandlerCapability.class);
            requireConfiguredCapability(executionPolicy, capability);
            JobDefinition proposed = new JobDefinition(key, handlerKey, parameters, executionPolicy, initialState, 1L, sharding, capability);
            insert("job", jobKey(key), proposed);
            return proposed;
        });
    }

    @Override
    public JobDefinition changeJobState(JobKey jobKey, long expectedVersion, JobDefinitionState nextState) {
        return atomic(() -> {
            JobDefinition job = required(findJob(jobKey));
            requireState(job.version() == expectedVersion, "定义版本已变化");
            if (job.state() == nextState) {
                return job;
            }
            requireState(job.state() != JobDefinitionState.RETIRED, "退役定义不能恢复");
            JobDefinition changed = new JobDefinition(job.key(), job.handlerKey(), job.parameters(), job.executionPolicy(), nextState, job.version() + 1, job.sharding(), job.handlerCapability());
            save("job", jobKey(jobKey), changed);
            return changed;
        });
    }

    @Override
    public JobRun acceptRun(AcceptJobRunRequest request) {
        return atomic(() -> {
            JobKey key = request.definition().key();
            String triggerKey = key(key.application(), key.name(), request.triggerId());
            String previousRunId = read("trigger", triggerKey, String.class);
            if (previousRunId != null) {
                JobRun previous = required(findRun(previousRunId));
                requireState(previous.sharding() == null, "触发身份已用于分片运行");
                return previous;
            }
            JobDefinition current = required(findJob(key));
            requireState(current.sharding() == null, "固定分片定义必须使用分片受理");
            requireState(current.version() == request.definition().version(), "定义版本已变化");
            requireState(current.state() == JobDefinitionState.ENABLED, "定义不允许新运行");
            HandlerCapability capability = capabilityForNewRun(current);
            requireState(!hasUnsafeExecution(key, null), "旧执行尚未核实，不能开始新运行");
            requireState(all("run", JobRun.class).stream().noneMatch(run -> run.jobKey().equals(key) && run.state() == JobRunState.OPEN),
                    "任务已有未结束运行");
            JobRun run = new JobRun(UUID.randomUUID().toString(), key, current.version(), current.handlerKey(),
                    current.parameters(), current.executionPolicy(), request.triggerId(), request.scheduledAt(), clock.instant(), JobRunState.OPEN, null, 1L, null, capability);
            insert("run", run.runId(), run);
            for (JobWorkInput input : request.workItems()) {
                JobWorkItem work = new JobWorkItem(UUID.randomUUID().toString(), run.runId(), input.workKey(), input.parameters(),
                        JobWorkItemState.READY, null, false, clock.instant(), 1L);
                insert("work", work.workItemId(), work);
            }
            insert("trigger", triggerKey, run.runId());
            return run;
        });
    }

    @Override
    public JobRun acceptShardRun(JobKey jobKey, long expectedVersion, String triggerId, Instant scheduledAt, @Nullable String parameters) {
        return atomic(() -> {
            String triggerKey = key(jobKey.application(), jobKey.name(), triggerId);
            String previousRunId = read("trigger", triggerKey, String.class);
            if (previousRunId != null) {
                JobRun previous = required(findRun(previousRunId));
                requireState(previous.sharding() != null, "触发身份已用于旧工作运行");
                ShardTrigger receipt = required(read("shard_trigger", triggerKey, ShardTrigger.class));
                if (!Objects.equals(receipt.parameters(), parameters)) {
                    throw new SchedulerException(SchedulerError.REQUEST_CONFLICT, "触发请求内容已变化");
                }
                return previous;
            }
            JobDefinition current = required(findJob(jobKey));
            requireState(current.version() == expectedVersion && current.state() == JobDefinitionState.ENABLED, "定义版本或状态已变化");
            HandlerCapability capability = capabilityForNewRun(current);
            Sharding sharding = required(current.sharding());
            requireState(!hasUnsafeExecution(jobKey, null), "旧执行尚未核实");
            requireState(all("run", JobRun.class).stream().noneMatch(run -> run.jobKey().equals(jobKey) && run.state() == JobRunState.OPEN), "任务已有未结束运行");
            String effective = parameters == null ? current.parameters() : parameters;
            JobRun run = new JobRun(UUID.randomUUID().toString(), jobKey, current.version(), current.handlerKey(), effective,
                    current.executionPolicy(), triggerId, scheduledAt, clock.instant(), JobRunState.OPEN, null, 1L, sharding, capability);
            insert("run", run.runId(), run);
            for (int index = 0; index < sharding.count(); index++) {
                JobWorkItem work = new JobWorkItem(UUID.randomUUID().toString(), run.runId(), Integer.toString(index), effective,
                        JobWorkItemState.READY, null, false, clock.instant(), 1L, new Shard(index, sharding.count(), sharding.parameters().get(index)));
                insert("work", work.workItemId(), work);
            }
            insert("trigger", triggerKey, run.runId());
            insert("shard_trigger", triggerKey, new ShardTrigger(expectedVersion, scheduledAt, parameters));
            return run;
        });
    }

    @Override
    public List<ExecutionAssignment> claim(ClaimWorkRequest request, Duration leaseDuration) {
        return atomic(() -> claimInternal(request, leaseDuration, false, clock.instant()));
    }

    @Override
    public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request, Duration leaseDuration) {
        return atomic(() -> {
            Instant now = clock.instant();
            return claimInternal(request, leaseDuration, true, now).stream().map(assignment -> {
                JobWorkItem work = required(findWorkItem(assignment.context().workItemId()));
                Shard shard = required(work.shard());
                WorkContext old = assignment.context();
                JobContext context = new JobContext(old.jobKey(), old.runId(), work.workItemId(), shard.index(), shard.count(), shard.parameter(), old.attemptId(), old.attemptNumber(), old.scheduledAt());
                return new ShardExecutionAssignment(context, assignment.handlerKey(), assignment.parameters(), assignment.leaseExpiresAt(), assignment.deadlineAt(), now,
                        request.handlerCapabilities().get(assignment.handlerKey()));
            }).toList();
        });
    }

    private List<ExecutionAssignment> claimInternal(ClaimWorkRequest request, Duration leaseDuration, boolean shards, Instant now) {
        requireState(shards || !request.startGated(), "旧工作协议不支持开始许可");
        String requestKey = key(request.application(), request.workerId(), request.requestId());
        ClaimReceipt previous = read("claim", requestKey, ClaimReceipt.class);
        if (previous != null) {
            requireSameRequest(previous.request(), request);
            requireState(previous.shards() == shards, "领取身份已用于其他工作类型");
            for (ExecutionAssignment assignment : previous.assignments()) {
                ExecutionAttempt attempt = findAttempt(assignment.context().attemptId());
                JobWorkItem work = findWorkItem(assignment.context().workItemId());
                if (attempt == null || work == null || !attempt.workItemId().equals(work.workItemId())
                        || !current(request.workerId(), attempt, work) || !validTime(attempt, now)
                        || !assignment.leaseExpiresAt().isAfter(now) || !assignment.deadlineAt().isAfter(now)) {
                    throw new SchedulerException(SchedulerError.EXECUTION_EXPIRED, "原领取批次的授权已失效");
                }
                JobRun run = required(findRun(work.runId()));
                requireState(!hasUnsafeExecution(run.jobKey(), run.runId(), now), "同任务的旧执行尚未核实");
                requireState(supportsBinding(run, work, request), "原领取绑定与运行能力不兼容");
            }
            return previous.assignments();
        }
        requirePositive(leaseDuration);
        List<ExecutionAssignment> assignments = new ArrayList<>();
        for (JobWorkItem work : all("work", JobWorkItem.class)) {
            if (assignments.size() == request.capacity()) {
                break;
            }
            if (work.state() != JobWorkItemState.READY || work.availableAt().isAfter(now)) {
                continue;
            }
            JobRun run = required(findRun(work.runId()));
            boolean applicationMatches = run.jobKey().application().equals(request.application());
            boolean handlerMatches = request.handlerKeys().contains(run.handlerKey());
            if (!applicationMatches || !handlerMatches || stopped(run, now)) {
                continue;
            }
            if (!supportsBinding(run, work, request)) {
                continue;
            }
            Sharding configuration = run.sharding();
            Shard shard = work.shard();
            requireState((configuration == null) == (shard == null), "运行与工作分片信息不一致");
            if (configuration != null && shard != null) {
                requireState(shard.count() == configuration.count()
                        && Objects.equals(shard.parameter(), configuration.parameters().get(shard.index()))
                        && work.parameters().equals(run.parameters()), "分片信息与运行快照不一致");
            }
            if ((shard != null) != shards) {
                continue;
            }
            if (hasUnsafeExecution(run.jobKey(), run.runId(), now)) {
                continue;
            }
            int attemptNumber = attempts(work.workItemId()).size() + 1;
            if (budgetAttempts(work.workItemId()) >= run.executionPolicy().maxAttempts()) {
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
            insert("attempt", attempt.attemptId(), attempt);
            saveWork(work, JobWorkItemState.CLAIMED, attempt.attemptId(), work.unresolvedExecution(), work.availableAt());
            WorkContext context = new WorkContext(run.jobKey(), run.runId(), work.workItemId(), work.workKey(), attempt.attemptId(), attemptNumber, run.scheduledAt());
            assignments.add(new ExecutionAssignment(context, run.handlerKey(), work.parameters(), expiresAt, deadline));
        }
        ClaimReceipt receipt = new ClaimReceipt(request, assignments, shards);
        if (!assignments.isEmpty()) {
            insert("claim", requestKey, receipt);
        }
        return receipt.assignments();
    }

    @Override
    public LeaseRenewal startAttempt(String attemptId, String workerId, String startRequestId) {
        return atomic(() -> {
            requireState(!startRequestId.isBlank(), "开始请求身份不能为空");
            Instant now = clock.instant();
            ExecutionAttempt attempt = required(findAttempt(attemptId));
            JobWorkItem work = required(findWorkItem(attempt.workItemId()));
            requireValidCurrent(workerId, attempt, work, now);
            JobRun run = required(findRun(work.runId()));
            requireState(!stopped(run, now), "运行已停止，不能发放开始许可");
            requireState(!hasUnsafeExecution(run.jobKey(), run.runId(), now), "同任务的旧执行尚未核实");
            if (attempt.state() == ExecutionAttemptState.ACTIVE) {
                requireState(attempt.startRequestId() != null, "旧协议授权不能使用开始许可");
                requireSameRequest(attempt.startRequestId(), startRequestId);
            } else {
                requireState(attempt.state() == ExecutionAttemptState.GRANTED, "授权无法开始");
                ExecutionAttempt started = new ExecutionAttempt(attempt.attemptId(), attempt.workItemId(), attempt.attemptNumber(), attempt.workerId(),
                        ExecutionAttemptState.ACTIVE, attempt.claimedAt(), attempt.leaseExpiresAt(), attempt.deadlineAt(), null, null, startRequestId);
                save("attempt", attempt.attemptId(), started);
            }
            return new LeaseRenewal(attempt.leaseExpiresAt(), false, now);
        });
    }

    @Override
    public void releaseNotStarted(String attemptId, String workerId, String releaseRequestId, String reason) {
        atomic(() -> {
            requireState(!releaseRequestId.isBlank() && !reason.isBlank(), "释放请求身份和原因不能为空");
            ReleaseReceipt requested = new ReleaseReceipt(workerId, releaseRequestId, reason);
            ReleaseReceipt previous = read("release", attemptId, ReleaseReceipt.class);
            if (previous != null) {
                requireSameRequest(previous, requested);
                return true;
            }
            Instant now = clock.instant();
            ExecutionAttempt attempt = required(findAttempt(attemptId));
            JobWorkItem work = required(findWorkItem(attempt.workItemId()));
            requireValidCurrent(workerId, attempt, work, now);
            requireState(attempt.state() == ExecutionAttemptState.GRANTED, "授权已经开始或不支持未开始释放");
            JobRun run = required(findRun(work.runId()));
            JobWorkItemState nextState = ExecutionTransitions.afterNotStarted(run, work, now);
            endAttempt(attempt, ExecutionAttemptState.REJECTED, reason, now);
            saveWork(work, nextState, null, work.unresolvedExecution(), work.availableAt());
            insert("release", attemptId, requested);
            return true;
        });
    }

    @Override
    public LeaseRenewal renew(String attemptId, String workerId, Duration leaseDuration) {
        return atomic(() -> {
            requirePositive(leaseDuration);
            Instant now = clock.instant();
            ExecutionAttempt attempt = required(findAttempt(attemptId));
            JobWorkItem work = required(findWorkItem(attempt.workItemId()));
            requireValidCurrent(workerId, attempt, work, now);
            Instant expiresAt = earlier(now.plus(leaseDuration), attempt.deadlineAt());
            if (expiresAt.isBefore(attempt.leaseExpiresAt())) {
                expiresAt = attempt.leaseExpiresAt();
            }
            ExecutionAttempt renewed = new ExecutionAttempt(attempt.attemptId(), attempt.workItemId(), attempt.attemptNumber(), attempt.workerId(),
                    attempt.state(), attempt.claimedAt(), expiresAt, attempt.deadlineAt(), null, null, attempt.startRequestId());
            save("attempt", attempt.attemptId(), renewed);
            return new LeaseRenewal(expiresAt, stopped(required(findRun(work.runId())), now), now);
        });
    }

    @Override
    public void reportAttempt(ReportExecutionRequest request) {
        atomic(() -> {
            completeAttemptInTransaction(request, null, null, null);
            return true;
        });
    }

    @Override
    public boolean completeAttempt(ReportExecutionRequest request, long expectedRunVersion, long expectedWorkVersion,
                                   JobWorkItemState nextState) {
        return atomic(() -> completeAttemptInTransaction(request, expectedRunVersion, expectedWorkVersion, nextState));
    }

    private boolean completeAttemptInTransaction(ReportExecutionRequest request, @Nullable Long expectedRunVersion,
                                                 @Nullable Long expectedWorkVersion, @Nullable JobWorkItemState expectedState) {
            ReportExecutionRequest previous = read("report", request.attemptId(), ReportExecutionRequest.class);
            if (previous != null) {
                requireSameRequest(previous, request);
                return true;
            }
            ExecutionAttempt attempt = required(findAttempt(request.attemptId()));
            JobWorkItem work = required(findWorkItem(attempt.workItemId()));
            JobRun run = required(findRun(work.runId()));
            requireValidCurrent(request.workerId(), attempt, work);
            requireState(attempt.state() == ExecutionAttemptState.ACTIVE, "尚未获得开始许可");
            if ((expectedRunVersion != null && run.version() != expectedRunVersion)
                    || (expectedWorkVersion != null && work.version() != expectedWorkVersion)) {
                return false;
            }
            boolean unresolved = work.unresolvedExecution() || request.outcome() == ExecutionOutcome.UNCONFIRMED;
            Instant recordedAt = clock.instant();
            JobWorkItemState nextState = ExecutionTransitions.afterReport(run, work, request, budgetAttempts(work.workItemId()), recordedAt);
            requireState(expectedState == null || expectedState == nextState, "后继状态与执行事实和策略不符");
            validateCompletion(request.outcome(), run, nextState, unresolved);
            validateRetry(run, work, nextState, unresolved);
            ExecutionAttemptState outcome = switch (request.outcome()) {
                case SUCCEEDED -> ExecutionAttemptState.SUCCEEDED;
                case FAILED -> ExecutionAttemptState.FAILED;
                case STOPPED -> ExecutionAttemptState.CANCELLED;
                case UNCONFIRMED -> ExecutionAttemptState.UNCONFIRMED;
            };
            endAttempt(attempt, outcome, request.detail(), recordedAt);
            saveWork(work, nextState, null, unresolved, nextAvailability(run, work, nextState, recordedAt));
            insert("report", attempt.attemptId(), request);
            return true;
    }

    @Override
    public boolean expireAttempt(String attemptId, String workerId) {
        return atomic(() -> expireAttemptInTransaction(attemptId, workerId, null, null, null));
    }

    @Override
    public boolean expireAttempt(String attemptId, String workerId, long expectedRunVersion, long expectedWorkVersion,
                                 JobWorkItemState nextState) {
        return atomic(() -> expireAttemptInTransaction(attemptId, workerId, expectedRunVersion, expectedWorkVersion, nextState));
    }

    private boolean expireAttemptInTransaction(String attemptId, String workerId, @Nullable Long expectedRunVersion,
                                               @Nullable Long expectedWorkVersion, @Nullable JobWorkItemState expectedState) {
        ExecutionAttempt attempt = required(findAttempt(attemptId));
        JobWorkItem work = required(findWorkItem(attempt.workItemId()));
        JobRun run = required(findRun(work.runId()));
        if ((expectedRunVersion != null && run.version() != expectedRunVersion)
                || (expectedWorkVersion != null && work.version() != expectedWorkVersion)) {
            return false;
        }
        Instant recordedAt = clock.instant();
        if (!current(workerId, attempt, work) || (attempt.leaseExpiresAt().isAfter(recordedAt) && attempt.deadlineAt().isAfter(recordedAt))) {
            return false;
        }
        if (attempt.state() == ExecutionAttemptState.GRANTED) {
            JobWorkItemState nextState = ExecutionTransitions.afterNotStarted(run, work, recordedAt);
            requireState(expectedState == null || nextState == expectedState, "过期后继与当前事实不符");
            endAttempt(attempt, ExecutionAttemptState.REJECTED, "授权在开始许可前到期", recordedAt);
            saveWork(work, nextState, null, work.unresolvedExecution(), work.availableAt());
            return true;
        }
        JobWorkItemState nextState = ExecutionTransitions.afterExpiry(run, budgetAttempts(work.workItemId()), recordedAt);
        requireState(expectedState == null || nextState == expectedState, "过期后继与当前事实不符");
        endAttempt(attempt, ExecutionAttemptState.EXPIRED, "授权到期", recordedAt);
        saveWork(work, nextState, null, true, nextAvailability(run, work, nextState, recordedAt));
        return true;
    }

    @Override
    public JobRun requestCancellation(String runId) {
        return atomic(() -> {
            JobRun run = required(findRun(runId));
            if (run.state() != JobRunState.OPEN || run.cancelRequestedAt() != null) {
                return run;
            }
            return saveRun(run, run.state(), clock.instant());
        });
    }

    @Override
    public boolean stopWorkItem(String workItemId) {
        return atomic(() -> stopWorkItemInTransaction(workItemId, null, null, null));
    }

    @Override
    public boolean stopWorkItem(String workItemId, long expectedRunVersion, long expectedWorkVersion, JobWorkItemState nextState) {
        return atomic(() -> stopWorkItemInTransaction(workItemId, expectedRunVersion, expectedWorkVersion, nextState));
    }

    private boolean stopWorkItemInTransaction(String workItemId, @Nullable Long expectedRunVersion, @Nullable Long expectedWorkVersion,
                                              @Nullable JobWorkItemState expectedState) {
        JobWorkItem work = required(findWorkItem(workItemId));
        JobRun run = required(findRun(work.runId()));
        if ((expectedRunVersion != null && run.version() != expectedRunVersion)
                || (expectedWorkVersion != null && work.version() != expectedWorkVersion) || work.state() != JobWorkItemState.READY) {
            return false;
        }
        Instant recordedAt = clock.instant();
        if (expectedState == null && !stopped(run, recordedAt)) {
            return false;
        }
        JobWorkItemState nextState = ExecutionTransitions.afterStop(run, work, recordedAt);
        requireState(expectedState == null || nextState == expectedState, "停止结果与历史执行事实不符");
        saveWork(work, nextState, null, work.unresolvedExecution(), work.availableAt());
        return true;
    }

    @Override
    public JobWorkItem resolveWorkItem(ResolveWorkItemRequest request) {
        return atomic(() -> {
            String requestKey = key(request.workItemId(), request.requestId());
            ResolutionReceipt previous = read("resolution", requestKey, ResolutionReceipt.class);
            if (previous != null) {
                requireSameRequest(previous.request(), request);
                return previous.result();
            }
            JobWorkItem work = required(findWorkItem(request.workItemId()));
            JobRun run = required(findRun(work.runId()));
            requireState(work.version() == request.expectedVersion(), "核实依据版本已变化");
            requireState(!request.reason().isBlank() && !request.evidence().isBlank(), "处置必须有原因和依据");
            requireState(!request.operatorId().isBlank(), "处置必须有可信操作人");
            if (request.action() == WorkItemResolutionAction.CONFIRM_EXECUTION_SAFE) {
                requireState(work.unresolvedExecution(), "没有待核实的执行风险");
                requireState(work.state() != JobWorkItemState.CLAIMED
                        && attempts(work.workItemId()).stream().noneMatch(H2SchedulerStore::hasAuthorization), "仍存在活动执行授权");
                JobWorkItem result = saveWork(work, work.state(), null, false, work.availableAt());
                insert("resolution", requestKey, new ResolutionReceipt(request, result, clock.instant()));
                return result;
            }
            requireState(work.state() == JobWorkItemState.BLOCKED, "仅处置待核实工作");
            JobWorkItemState next;
            boolean unresolved = work.unresolvedExecution();
            Instant availableAt = work.availableAt();
            switch (request.action()) {
                case CONFIRM_SUCCEEDED -> {
                    next = JobWorkItemState.SUCCEEDED;
                }
                case CONFIRM_FAILED -> {
                    next = JobWorkItemState.FAILED;
                }
                case RETRY -> {
                    requireRetryBudget(run, work);
                    next = JobWorkItemState.READY;
                    availableAt = clock.instant().plus(run.executionPolicy().retryDelay());
                }
                case ABANDON -> next = JobWorkItemState.ABANDONED;
                case CONFIRM_EXECUTION_SAFE -> throw new IllegalStateException("执行风险核实已单独处理");
                default -> throw new IllegalArgumentException("不支持的处置动作");
            }
            JobWorkItem result = saveWork(work, next, null, unresolved, availableAt);
            insert("resolution", requestKey, new ResolutionReceipt(request, result, clock.instant()));
            return result;
        });
    }

    @Override
    public boolean closeRun(String runId, long expectedVersion) {
        return atomic(() -> {
            JobRun run = required(findRun(runId));
            if (run.state() != JobRunState.OPEN) {
                return true;
            }
            if (run.version() != expectedVersion) {
                return false;
            }
            // acceptRun 将完整集合与 Run 一起提交；此模拟器没有运行中追加工作入口。
            List<JobWorkItem> workItems = works(runId);
            for (JobWorkItem work : workItems) {
                boolean activeAttempt = attempts(work.workItemId()).stream().anyMatch(H2SchedulerStore::hasAuthorization);
                if (activeAttempt) {
                    return false;
                }
            }
            List<JobWorkItemState> states = workItems.stream().map(JobWorkItem::state).toList();
            JobRunState result = JobRunState.aggregate(states, true);
            if (result == JobRunState.OPEN) {
                return false;
            }
            saveRun(run, result, run.cancelRequestedAt());
            return true;
        });
    }

    @Override
    public @Nullable JobDefinition findJob(JobKey key) {
        return read("job", jobKey(key), JobDefinition.class);
    }

    @Override
    public @Nullable JobRun findRun(String runId) {
        return read("run", runId, JobRun.class);
    }

    @Override
    public @Nullable JobWorkItem findWorkItem(String workItemId) {
        return read("work", workItemId, JobWorkItem.class);
    }

    @Override
    public @Nullable ExecutionAttempt findAttempt(String attemptId) {
        return read("attempt", attemptId, ExecutionAttempt.class);
    }

    @Override
    public List<JobRun> queryOpenRuns(@Nullable String afterRunId, int limit) {
        return page(all("run", JobRun.class).stream().filter(run -> run.state() == JobRunState.OPEN).toList(), afterRunId, limit, JobRun::runId);
    }

    @Override
    public List<JobRun> queryRuns(JobKey key, @Nullable String afterRunId, int limit) {
        return page(all("run", JobRun.class).stream().filter(run -> run.jobKey().equals(key)).toList(), afterRunId, limit, JobRun::runId);
    }

    @Override
    public List<JobWorkItem> queryWorkItems(String runId, @Nullable String afterWorkItemId, int limit) {
        return page(works(runId), afterWorkItemId, limit, JobWorkItem::workItemId);
    }

    @Override
    public List<ExecutionAttempt> queryAttempts(String workItemId, int afterAttemptNumber, int limit) {
        requireState(limit > 0 && afterAttemptNumber >= 0, "分页参数不合法");
        return attempts(workItemId).stream().filter(attempt -> attempt.attemptNumber() > afterAttemptNumber).limit(limit).toList();
    }

    private <T> T atomic(Supplier<T> action) {
        try {
            return transaction.execute(status -> {
                jdbc.queryForObject("SELECT id FROM simulation_lock WHERE id = 1 FOR UPDATE", Integer.class);
                return action.get();
            });
        } catch (DataAccessException error) {
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "H2 模拟存储事务失败", error);
        }
    }

    private <T> @Nullable T read(String kind, String key, Class<T> type) {
        List<T> values = select(kind, key, type);
        if (values.isEmpty()) {
            return null;
        }
        return values.getFirst();
    }

    private <T> List<T> select(String kind, @Nullable String key, Class<T> type) {
        try {
            if (key == null) {
                return jdbc.query("SELECT record_value FROM simulation_record WHERE record_kind = ? ORDER BY record_key",
                        (rs, row) -> mapper.readValue(rs.getString(1), type), kind);
            }
            return jdbc.query("SELECT record_value FROM simulation_record WHERE record_kind = ? AND record_key = ?",
                    (rs, row) -> mapper.readValue(rs.getString(1), type), kind, key);
        } catch (DataAccessException error) {
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "H2 模拟存储读取失败", error);
        }
    }

    private <T> List<T> all(String kind, Class<T> type) {
        return select(kind, null, type);
    }

    private void save(String kind, String key, Object value) {
        jdbc.update("MERGE INTO simulation_record (record_kind, record_key, record_value) KEY (record_kind, record_key) VALUES (?, ?, ?)",
                kind, key, mapper.writeValueAsString(value));
    }

    private void insert(String kind, String key, Object value) {
        jdbc.update("INSERT INTO simulation_record (record_kind, record_key, record_value) VALUES (?, ?, ?)", kind, key, mapper.writeValueAsString(value));
    }

    private JobWorkItem saveWork(JobWorkItem work, JobWorkItemState state, @Nullable String currentAttemptId, boolean unresolved, Instant availableAt) {
        JobWorkItem result = new JobWorkItem(work.workItemId(), work.runId(), work.workKey(), work.parameters(), state,
                currentAttemptId, unresolved, availableAt, work.version() + 1, work.shard());
        save("work", result.workItemId(), result);
        return result;
    }

    private JobRun saveRun(JobRun run, JobRunState state, @Nullable Instant cancelRequestedAt) {
        JobRun result = new JobRun(run.runId(), run.jobKey(), run.definitionVersion(), run.handlerKey(), run.parameters(), run.executionPolicy(),
                run.triggerId(), run.scheduledAt(), run.acceptedAt(), state, cancelRequestedAt, run.version() + 1, run.sharding(), run.handlerCapability());
        save("run", result.runId(), result);
        return result;
    }

    private void endAttempt(ExecutionAttempt attempt, ExecutionAttemptState state, @Nullable String detail, Instant recordedAt) {
        save("attempt", attempt.attemptId(), new ExecutionAttempt(attempt.attemptId(), attempt.workItemId(), attempt.attemptNumber(), attempt.workerId(),
                state, attempt.claimedAt(), attempt.leaseExpiresAt(), attempt.deadlineAt(), recordedAt, detail, attempt.startRequestId()));
    }

    private List<JobWorkItem> works(String runId) {
        return all("work", JobWorkItem.class).stream().filter(work -> work.runId().equals(runId)).toList();
    }

    private List<ExecutionAttempt> attempts(String workItemId) {
        return all("attempt", ExecutionAttempt.class).stream().filter(attempt -> attempt.workItemId().equals(workItemId))
                .sorted(Comparator.comparingInt(ExecutionAttempt::attemptNumber)).toList();
    }

    private int budgetAttempts(String workItemId) {
        return (int) attempts(workItemId).stream().filter(attempt -> attempt.state() != ExecutionAttemptState.REJECTED).count();
    }

    private void requireConfiguredCapability(ExecutionPolicy policy, @Nullable HandlerCapability capability) {
        if (capability == null) {
            requireState(policy.recoveryMode() == RecoveryMode.NONE, "未声明处理器能力不能启用自动恢复");
        } else {
            requireState(capability.supports(required(policy.recoveryMode())), "恢复策略超出处理器能力");
        }
    }

    private @Nullable HandlerCapability capabilityForNewRun(JobDefinition definition) {
        HandlerCapability declared = read("handler_capability", key(definition.key().application(), definition.handlerKey()), HandlerCapability.class);
        HandlerCapability capability = definition.handlerCapability();
        if (capability != null) {
            requireState(capability.equals(declared), "处理器声明与定义不匹配");
        } else {
            capability = declared;
        }
        requireConfiguredCapability(definition.executionPolicy(), capability);
        return capability;
    }

    private boolean supportsBinding(JobRun run, JobWorkItem work, ClaimWorkRequest request) {
        HandlerCapability expected = run.handlerCapability();
        if (expected == null) {
            return run.executionPolicy().recoveryMode() == RecoveryMode.NONE && !work.unresolvedExecution()
                    && request.handlerCapabilities().isEmpty();
        }
        HandlerCapability declared = read("handler_capability", key(run.jobKey().application(), run.handlerKey()), HandlerCapability.class);
        HandlerCapability local = request.handlerCapabilities().get(run.handlerKey());
        return expected.equals(declared) && local != null && expected.permits(local)
                && local.supports(required(run.executionPolicy().recoveryMode()));
    }

    private boolean hasUnsafeExecution(JobKey jobKey, @Nullable String excludedRunId) {
        return hasUnsafeExecution(jobKey, excludedRunId, clock.instant());
    }

    private boolean hasUnsafeExecution(JobKey jobKey, @Nullable String excludedRunId, Instant now) {
        for (JobRun previous : all("run", JobRun.class)) {
            if (!previous.jobKey().equals(jobKey) || previous.runId().equals(excludedRunId)) {
                continue;
            }
            for (JobWorkItem work : works(previous.runId())) {
                if (work.unresolvedExecution()) {
                    return true;
                }
                for (ExecutionAttempt attempt : attempts(work.workItemId())) {
                    if (hasAuthorization(attempt) && !validTime(attempt, now)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private boolean stopped(JobRun run) {
        return stopped(run, clock.instant());
    }

    private static boolean stopped(JobRun run, Instant now) {
        if (run.state() != JobRunState.OPEN || run.cancelRequestedAt() != null) {
            return true;
        }
        Duration timeout = run.executionPolicy().runTimeout();
        return timeout != null && !run.acceptedAt().plus(timeout).isAfter(now);
    }

    private boolean current(String workerId, ExecutionAttempt attempt, JobWorkItem work) {
        boolean ownerMatches = attempt.workerId().equals(workerId);
        boolean active = hasAuthorization(attempt) && work.state() == JobWorkItemState.CLAIMED;
        return ownerMatches && active && Objects.equals(work.currentAttemptId(), attempt.attemptId());
    }

    private static boolean hasAuthorization(ExecutionAttempt attempt) {
        return attempt.state() == ExecutionAttemptState.ACTIVE || attempt.state() == ExecutionAttemptState.GRANTED;
    }

    private boolean validTime(ExecutionAttempt attempt) {
        return validTime(attempt, clock.instant());
    }

    private static boolean validTime(ExecutionAttempt attempt, Instant now) {
        return attempt.leaseExpiresAt().isAfter(now) && attempt.deadlineAt().isAfter(now);
    }

    private void requireValidCurrent(String workerId, ExecutionAttempt attempt, JobWorkItem work) {
        requireValidCurrent(workerId, attempt, work, clock.instant());
    }

    private void requireValidCurrent(String workerId, ExecutionAttempt attempt, JobWorkItem work, Instant now) {
        if (!current(workerId, attempt, work)) {
            throw new SchedulerException(SchedulerError.EXECUTION_EXPIRED, "执行身份已失效");
        }
        if (!validTime(attempt, now)) {
            throw new SchedulerException(SchedulerError.EXECUTION_EXPIRED, "执行授权已过期");
        }
    }

    private void requireRetryBudget(JobRun run, JobWorkItem work) {
        requireState(!stopped(run), "已停止运行不能重试");
        requireState(budgetAttempts(work.workItemId()) < run.executionPolicy().maxAttempts(), "尝试预算已经耗尽");
    }

    private void validateRetry(JobRun run, JobWorkItem work, JobWorkItemState nextState, boolean unresolved) {
        if (nextState != JobWorkItemState.READY) {
            return;
        }
        requireRetryBudget(run, work);
        boolean permitted = unresolved ? run.executionPolicy().allowsUnconfirmedRecovery() : run.executionPolicy().allowsFailureRetry();
        requireState(permitted, "未声明适用的自动恢复能力");
    }

    private void validateCompletion(ExecutionOutcome outcome, JobRun run, JobWorkItemState nextState, boolean unresolved) {
        switch (outcome) {
            case SUCCEEDED -> requireState(nextState == JobWorkItemState.SUCCEEDED, "成功事实不能改写为其它结果");
            case UNCONFIRMED -> requireState(nextState == JobWorkItemState.BLOCKED || nextState == JobWorkItemState.READY, "未知事实需要核实或安全重试");
            case FAILED -> {
                if (unresolved) {
                    requireState(nextState == JobWorkItemState.BLOCKED || nextState == JobWorkItemState.READY, "失败不能清除历史未知");
                } else {
                    requireState(nextState == JobWorkItemState.FAILED || nextState == JobWorkItemState.READY, "失败后继不合法");
                }
            }
            case STOPPED -> {
                requireState(stopped(run), "没有停止请求或截止事实");
                JobWorkItemState expected = JobWorkItemState.FAILED;
                if (unresolved) {
                    expected = JobWorkItemState.BLOCKED;
                } else if (run.cancelRequestedAt() != null) {
                    expected = JobWorkItemState.CANCELLED;
                }
                requireState(nextState == expected, "协作退出的后继与事实不符");
            }
        }
    }

    private static Instant nextAvailability(JobRun run, JobWorkItem work, JobWorkItemState nextState, Instant recordedAt) {
        if (nextState == JobWorkItemState.READY) {
            return recordedAt.plus(run.executionPolicy().retryDelay());
        }
        return work.availableAt();
    }

    private static Instant earlier(Instant left, Instant right) {
        if (left.isBefore(right)) {
            return left;
        }
        return right;
    }

    private static <T> T required(@Nullable T value) {
        if (value == null) {
            throw new SchedulerException(SchedulerError.NOT_FOUND, "指定对象不存在");
        }
        return value;
    }

    private static void requireState(boolean condition, String message) {
        if (!condition) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, message);
        }
    }

    private static void requirePositive(Duration duration) {
        requireState(!duration.isNegative() && !duration.isZero(), "租约时长必须为正");
    }

    private static void requireSameRequest(Object previous, Object current) {
        if (!previous.equals(current)) {
            throw new SchedulerException(SchedulerError.REQUEST_CONFLICT, "相同请求身份对应不同内容");
        }
    }

    private static <T> List<T> page(List<T> values, @Nullable String afterId, int limit, Function<T, String> id) {
        requireState(limit > 0, "分页条数必须为正");
        return values.stream().filter(value -> afterId == null || id.apply(value).compareTo(afterId) > 0)
                .sorted(Comparator.comparing(id)).limit(limit).toList();
    }

    public static String jobKey(JobKey jobKey) {
        return key(jobKey.application(), jobKey.name());
    }

    private static String key(String... parts) {
        StringBuilder result = new StringBuilder();
        for (String part : parts) {
            result.append(part.length()).append(':').append(part);
        }
        return result.toString();
    }

    /**
     * 固定原领取结果，使跨实例重放不产生新授权。
     */
    private record ClaimReceipt(ClaimWorkRequest request, List<ExecutionAssignment> assignments, boolean shards) {
        private ClaimReceipt {
            assignments = List.copyOf(assignments);
        }
    }

    private record ShardTrigger(long expectedVersion, Instant scheduledAt, @Nullable String parameters) {
    }

    private record ReleaseReceipt(String workerId, String requestId, String reason) {
    }

    /**
     * 保存处置依据、结果和时间，不改写原尝试历史。
     */
    private record ResolutionReceipt(ResolveWorkItemRequest request, JobWorkItem result, Instant resolvedAt) {
    }
}
