package com.wind.tianshu.support;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobContext;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.spi.SchedulerStore;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.AcceptJobRunRequest;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ExecutionAssignment;
import com.wind.tianshu.spi.model.JobWorkInput;
import com.wind.tianshu.spi.model.LeaseRenewal;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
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
    public JobDefinition createJob(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy, JobDefinitionState initialState) {
        return atomic(() -> {
            requireState(initialState != JobDefinitionState.RETIRED, "不能直接创建退役定义");
            JobDefinition proposed = new JobDefinition(key, handlerKey, parameters, executionPolicy, initialState, 1L);
            JobDefinition previous = findJob(key);
            if (previous != null) {
                boolean sameHandler = previous.handlerKey().equals(handlerKey);
                boolean sameParameters = previous.parameters().equals(parameters);
                boolean samePolicy = previous.executionPolicy().equals(executionPolicy);
                boolean sameState = previous.state() == initialState;
                if (!sameHandler || !sameParameters || !samePolicy || !sameState) {
                    throw new SchedulerException(SchedulerError.REQUEST_CONFLICT, "任务身份已存在且定义内容不同");
                }
                return previous;
            }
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
            JobDefinition changed = new JobDefinition(job.key(), job.handlerKey(), job.parameters(), job.executionPolicy(), nextState, job.version() + 1);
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
                return required(findRun(previousRunId));
            }
            JobDefinition current = required(findJob(key));
            requireState(current.version() == request.definition().version(), "定义版本已变化");
            requireState(current.state() == JobDefinitionState.ENABLED, "定义不允许新运行");
            JobRun run = new JobRun(UUID.randomUUID().toString(), key, current.version(), current.handlerKey(),
                    current.parameters(), current.executionPolicy(), request.triggerId(), request.scheduledAt(), clock.instant(), JobRunState.OPEN, null, 1L);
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
    public List<ExecutionAssignment> claim(ClaimWorkRequest request, Duration leaseDuration) {
        return atomic(() -> {
            String requestKey = key(request.application(), request.workerId(), request.requestId());
            ClaimReceipt previous = read("claim", requestKey, ClaimReceipt.class);
            if (previous != null) {
                requireSameRequest(previous.request(), request);
                for (ExecutionAssignment assignment : previous.assignments()) {
                    if (!assignment.leaseExpiresAt().isAfter(clock.instant())) {
                        throw new SchedulerException(SchedulerError.EXECUTION_EXPIRED, "原领取批次已经过期");
                    }
                }
                return previous.assignments();
            }
            requirePositive(leaseDuration);
            List<ExecutionAssignment> assignments = new ArrayList<>();
            for (JobWorkItem work : all("work", JobWorkItem.class)) {
                if (assignments.size() == request.capacity()) {
                    break;
                }
                if (work.state() != JobWorkItemState.READY || work.availableAt().isAfter(clock.instant())) {
                    continue;
                }
                JobRun run = required(findRun(work.runId()));
                boolean applicationMatches = run.jobKey().application().equals(request.application());
                boolean handlerMatches = request.handlerKeys().contains(run.handlerKey());
                if (!applicationMatches || !handlerMatches || stopped(run)) {
                    continue;
                }
                int attemptNumber = attempts(work.workItemId()).size() + 1;
                if (attemptNumber > run.executionPolicy().maxAttempts()) {
                    continue;
                }
                Instant now = clock.instant();
                Instant deadline = now.plus(run.executionPolicy().attemptTimeout());
                Duration runTimeout = run.executionPolicy().runTimeout();
                if (runTimeout != null) {
                    deadline = earlier(deadline, run.acceptedAt().plus(runTimeout));
                }
                Instant expiresAt = earlier(now.plus(leaseDuration), deadline);
                ExecutionAttempt attempt = new ExecutionAttempt(UUID.randomUUID().toString(), work.workItemId(), attemptNumber, request.workerId(),
                        ExecutionAttemptState.ACTIVE, now, expiresAt, deadline, null, null);
                insert("attempt", attempt.attemptId(), attempt);
                saveWork(work, JobWorkItemState.CLAIMED, attempt.attemptId(), work.unresolvedExecution(), work.availableAt());
                JobContext context = new JobContext(run.jobKey(), run.runId(), work.workItemId(), work.workKey(), attempt.attemptId(), attemptNumber, run.scheduledAt());
                assignments.add(new ExecutionAssignment(context, run.handlerKey(), work.parameters(), expiresAt, deadline));
            }
            ClaimReceipt receipt = new ClaimReceipt(request, assignments);
            if (!assignments.isEmpty()) {
                insert("claim", requestKey, receipt);
            }
            return receipt.assignments();
        });
    }

    @Override
    public LeaseRenewal renew(String attemptId, String workerId, Duration leaseDuration) {
        return atomic(() -> {
            requirePositive(leaseDuration);
            ExecutionAttempt attempt = required(findAttempt(attemptId));
            JobWorkItem work = required(findWorkItem(attempt.workItemId()));
            requireValidCurrent(workerId, attempt, work);
            Instant expiresAt = earlier(clock.instant().plus(leaseDuration), attempt.deadlineAt());
            if (expiresAt.isBefore(attempt.leaseExpiresAt())) {
                expiresAt = attempt.leaseExpiresAt();
            }
            ExecutionAttempt renewed = new ExecutionAttempt(attempt.attemptId(), attempt.workItemId(), attempt.attemptNumber(), attempt.workerId(),
                    attempt.state(), attempt.claimedAt(), expiresAt, attempt.deadlineAt(), null, null);
            save("attempt", attempt.attemptId(), renewed);
            return new LeaseRenewal(expiresAt, stopped(required(findRun(work.runId()))));
        });
    }

    @Override
    public boolean completeAttempt(ReportExecutionRequest request, long expectedRunVersion, long expectedWorkVersion,
                                   JobWorkItemState nextState) {
        return atomic(() -> {
            ReportExecutionRequest previous = read("report", request.attemptId(), ReportExecutionRequest.class);
            if (previous != null) {
                requireSameRequest(previous, request);
                return true;
            }
            ExecutionAttempt attempt = required(findAttempt(request.attemptId()));
            JobWorkItem work = required(findWorkItem(attempt.workItemId()));
            JobRun run = required(findRun(work.runId()));
            requireValidCurrent(request.workerId(), attempt, work);
            if (run.version() != expectedRunVersion || work.version() != expectedWorkVersion) {
                return false;
            }
            boolean unresolved = work.unresolvedExecution() || request.outcome() == ExecutionOutcome.UNCONFIRMED;
            validateCompletion(request.outcome(), run, nextState, unresolved);
            validateRetry(run, work, nextState);
            Instant recordedAt = clock.instant();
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
        });
    }

    @Override
    public boolean expireAttempt(String attemptId, String workerId, long expectedRunVersion, long expectedWorkVersion,
                                 JobWorkItemState nextState) {
        return atomic(() -> {
            ExecutionAttempt attempt = required(findAttempt(attemptId));
            JobWorkItem work = required(findWorkItem(attempt.workItemId()));
            JobRun run = required(findRun(work.runId()));
            if (run.version() != expectedRunVersion || work.version() != expectedWorkVersion) {
                return false;
            }
            if (!current(workerId, attempt, work) || validTime(attempt)) {
                return false;
            }
            requireState(nextState == JobWorkItemState.READY || nextState == JobWorkItemState.BLOCKED, "过期只能等待安全重试或核实");
            validateRetry(run, work, nextState);
            Instant recordedAt = clock.instant();
            endAttempt(attempt, ExecutionAttemptState.EXPIRED, "授权到期", recordedAt);
            saveWork(work, nextState, null, true, nextAvailability(run, work, nextState, recordedAt));
            return true;
        });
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
    public boolean stopWorkItem(String workItemId, long expectedRunVersion, long expectedWorkVersion, JobWorkItemState nextState) {
        return atomic(() -> {
            JobWorkItem work = required(findWorkItem(workItemId));
            JobRun run = required(findRun(work.runId()));
            if (run.version() != expectedRunVersion || work.version() != expectedWorkVersion || work.state() != JobWorkItemState.READY) {
                return false;
            }
            requireState(stopped(run), "运行尚未停止");
            JobWorkItemState expected = JobWorkItemState.FAILED;
            if (work.unresolvedExecution()) {
                expected = JobWorkItemState.BLOCKED;
            } else if (run.cancelRequestedAt() != null) {
                expected = JobWorkItemState.CANCELLED;
            }
            requireState(nextState == expected, "停止结果与历史执行事实不符");
            saveWork(work, nextState, null, work.unresolvedExecution(), work.availableAt());
            return true;
        });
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
            requireState(work.state() == JobWorkItemState.BLOCKED, "仅处置待核实工作");
            requireState(!request.reason().isBlank() && !request.evidence().isBlank(), "处置必须有原因和依据");
            requireState(!request.operatorId().isBlank(), "处置必须有可信操作人");
            JobWorkItemState next;
            boolean unresolved = work.unresolvedExecution();
            Instant availableAt = work.availableAt();
            switch (request.action()) {
                case CONFIRM_SUCCEEDED -> {
                    next = JobWorkItemState.SUCCEEDED;
                    unresolved = false;
                }
                case CONFIRM_FAILED -> {
                    next = JobWorkItemState.FAILED;
                    unresolved = false;
                }
                case RETRY -> {
                    requireRetryBudget(run, work);
                    next = JobWorkItemState.READY;
                    availableAt = clock.instant().plus(run.executionPolicy().retryDelay());
                }
                case ABANDON -> next = JobWorkItemState.ABANDONED;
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
                boolean activeAttempt = attempts(work.workItemId()).stream().anyMatch(attempt -> attempt.state() == ExecutionAttemptState.ACTIVE);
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
                currentAttemptId, unresolved, availableAt, work.version() + 1);
        save("work", result.workItemId(), result);
        return result;
    }

    private JobRun saveRun(JobRun run, JobRunState state, @Nullable Instant cancelRequestedAt) {
        JobRun result = new JobRun(run.runId(), run.jobKey(), run.definitionVersion(), run.handlerKey(), run.parameters(), run.executionPolicy(),
                run.triggerId(), run.scheduledAt(), run.acceptedAt(), state, cancelRequestedAt, run.version() + 1);
        save("run", result.runId(), result);
        return result;
    }

    private void endAttempt(ExecutionAttempt attempt, ExecutionAttemptState state, @Nullable String detail, Instant recordedAt) {
        save("attempt", attempt.attemptId(), new ExecutionAttempt(attempt.attemptId(), attempt.workItemId(), attempt.attemptNumber(), attempt.workerId(),
                state, attempt.claimedAt(), attempt.leaseExpiresAt(), attempt.deadlineAt(), recordedAt, detail));
    }

    private List<JobWorkItem> works(String runId) {
        return all("work", JobWorkItem.class).stream().filter(work -> work.runId().equals(runId)).toList();
    }

    private List<ExecutionAttempt> attempts(String workItemId) {
        return all("attempt", ExecutionAttempt.class).stream().filter(attempt -> attempt.workItemId().equals(workItemId))
                .sorted(Comparator.comparingInt(ExecutionAttempt::attemptNumber)).toList();
    }

    private boolean stopped(JobRun run) {
        if (run.state() != JobRunState.OPEN || run.cancelRequestedAt() != null) {
            return true;
        }
        Duration timeout = run.executionPolicy().runTimeout();
        return timeout != null && !run.acceptedAt().plus(timeout).isAfter(clock.instant());
    }

    private boolean current(String workerId, ExecutionAttempt attempt, JobWorkItem work) {
        boolean ownerMatches = attempt.workerId().equals(workerId);
        boolean active = attempt.state() == ExecutionAttemptState.ACTIVE && work.state() == JobWorkItemState.CLAIMED;
        return ownerMatches && active && Objects.equals(work.currentAttemptId(), attempt.attemptId());
    }

    private boolean validTime(ExecutionAttempt attempt) {
        return attempt.leaseExpiresAt().isAfter(clock.instant()) && attempt.deadlineAt().isAfter(clock.instant());
    }

    private void requireValidCurrent(String workerId, ExecutionAttempt attempt, JobWorkItem work) {
        if (!current(workerId, attempt, work)) {
            throw new SchedulerException(SchedulerError.EXECUTION_EXPIRED, "执行身份已失效");
        }
        if (!validTime(attempt)) {
            throw new SchedulerException(SchedulerError.EXECUTION_EXPIRED, "执行授权已过期");
        }
    }

    private void requireRetryBudget(JobRun run, JobWorkItem work) {
        requireState(!stopped(run), "已停止运行不能重试");
        requireState(attempts(work.workItemId()).size() < run.executionPolicy().maxAttempts(), "尝试预算已经耗尽");
    }

    private void validateRetry(JobRun run, JobWorkItem work, JobWorkItemState nextState) {
        if (nextState != JobWorkItemState.READY) {
            return;
        }
        requireRetryBudget(run, work);
        requireState(run.executionPolicy().replaySafe(), "未声明自动重放安全");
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
    private record ClaimReceipt(ClaimWorkRequest request, List<ExecutionAssignment> assignments) {
        private ClaimReceipt {
            assignments = List.copyOf(assignments);
        }
    }

    /**
     * 保存处置依据、结果和时间，不改写原尝试历史。
     */
    private record ResolutionReceipt(ResolveWorkItemRequest request, JobWorkItem result, Instant resolvedAt) {
    }
}
