package com.wind.tianshu.support.design;

import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.support.design.ExecutionTransitions.Transition;
import com.wind.tianshu.support.design.JobExecutionDesign.ExecutionAssignment;
import com.wind.tianshu.support.design.JobExecutionDesign.ExecutionAttempt;
import com.wind.tianshu.exception.WindJobFailureException;
import com.wind.tianshu.exception.WindJobFailureException.Kind;
import com.wind.tianshu.support.design.JobExecutionDesign.HandlerBinding;
import com.wind.tianshu.support.design.JobExecutionDesign.HandlerCapability;
import com.wind.tianshu.model.JobContext;
import com.wind.tianshu.support.design.JobExecutionDesign.JobDefinition;
import com.wind.tianshu.WindJobExecution;
import com.wind.tianshu.support.design.JobExecutionDesign.JobRun;
import com.wind.tianshu.support.design.JobExecutionDesign.JobShard;
import com.wind.tianshu.support.design.JobExecutionDesign.JobSpec;
import com.wind.tianshu.exception.JobStoppedException;
import com.wind.tianshu.support.design.enums.AttemptState;
import com.wind.tianshu.support.design.enums.RecoveryMode;
import com.wind.tianshu.support.design.enums.RunState;
import com.wind.tianshu.support.design.enums.ShardState;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * 候选执行契约的 H2 行为替身；复用现有测试表及事务锁，业务处理始终在调度事务外执行。
 * 为验证使用路径而合装调度、Worker 和存储，不作为生产分层、认证或心跳实现。
 * 本切片允许多轮并行以验证配置快照；不宣称已经验证正式的运行重叠策略。
 *
 * @author wuxp
 * @since 2026-10-28
 */
@NullMarked
public final class H2JobExecutionDesign {

    private final JdbcTemplate jdbc;

    private final TransactionTemplate transaction;

    private final JsonMapper mapper;

    private final Clock clock;

    public H2JobExecutionDesign(JdbcTemplate jdbc, PlatformTransactionManager transactionManager, JsonMapper mapper, Clock clock) {
        this.jdbc = jdbc;
        this.transaction = new TransactionTemplate(transactionManager);
        this.mapper = mapper;
        this.clock = clock;
    }

    public JobDefinition createJob(JobKey key, JobSpec spec) {
        return atomic(() -> {
            JobDefinition previous = read("design_job", key(key.application(), key.name()), JobDefinition.class);
            if (previous != null) {
                require(previous.spec().equals(spec), SchedulerError.REQUEST_CONFLICT, "已存在的定义不能被启动配置覆盖");
                return previous;
            }
            requireConfiguredCapability(key.application(), spec);
            JobDefinition definition = new JobDefinition(key, spec, 1L);
            insert("design_job", key(key.application(), key.name()), definition);
            return definition;
        });
    }

    public JobDefinition updateJob(JobKey key, long expectedVersion, JobSpec spec) {
        return atomic(() -> {
            JobDefinition current = getJob(key);
            require(current.version() == expectedVersion, SchedulerError.STATE_CONFLICT, "定义版本已经变化");
            requireConfiguredCapability(key.application(), spec);
            JobDefinition updated = new JobDefinition(key, spec, current.version() + 1);
            save("design_job", key(key.application(), key.name()), updated);
            return updated;
        });
    }

    /**
     * 声明应用处理器的安全上限；相同声明幂等，不兼容变更使用新的处理器标识。
     */
    public void declareHandler(String application, String handlerKey, HandlerCapability capability) {
        atomic(() -> {
            String declarationKey = key(application, handlerKey);
            HandlerCapability previous = read("design_capability", declarationKey, HandlerCapability.class);
            if (previous != null) {
                require(previous.equals(capability), SchedulerError.REQUEST_CONFLICT, "处理器能力声明冲突");
            } else {
                insert("design_capability", declarationKey, capability);
            }
            return true;
        });
    }

    private void requireConfiguredCapability(String application, JobSpec spec) {
        HandlerCapability declared = read("design_capability", key(application, spec.handlerKey()), HandlerCapability.class);
        RecoveryMode requested = spec.recoveryPolicy().mode();
        if (requested != RecoveryMode.NONE) {
            require(declared != null && declared.supports(requested), SchedulerError.STATE_CONFLICT, "恢复策略超出处理器声明");
        }
    }

    public JobRun triggerJob(JobKey jobKey, String requestId, @Nullable String parameters) {
        return atomic(() -> {
            String triggerKey = key(jobKey.application(), jobKey.name(), requestId);
            TriggerReceipt previous = read("design_trigger", triggerKey, TriggerReceipt.class);
            if (previous != null) {
                require(Objects.equals(previous.parameters(), parameters), SchedulerError.REQUEST_CONFLICT, "同一请求的业务输入不能改变");
                return getRun(previous.runId());
            }
            requireNoUnsafeExecution(jobKey);
            JobDefinition definition = getJob(jobKey);
            JobRun run = createRun(definition, clock.instant(), parameters);
            insert("design_trigger", triggerKey, new TriggerReceipt(parameters, run.runId()));
            return run;
        });
    }

    public void configureSchedule(JobKey jobKey, long definitionVersion, String expression, ZoneId zone) {
        atomic(() -> {
            JobDefinition definition = getJob(jobKey);
            require(definition.version() == definitionVersion, SchedulerError.STATE_CONFLICT, "定义版本已经变化");
            String scheduleKey = key(jobKey.application(), jobKey.name());
            ScheduleCursor previous = read("design_schedule", scheduleKey, ScheduleCursor.class);
            if (previous != null && previous.definitionVersion() == definitionVersion) {
                require(previous.expression().equals(expression) && previous.zone().equals(zone.getId()),
                        SchedulerError.REQUEST_CONFLICT, "同一版本的计划配置不能改变");
                return true;
            }
            ScheduleCursor cursor = new ScheduleCursor(definitionVersion, expression, zone.getId(), nextFire(expression, zone, clock.instant()));
            if (previous == null) {
                insert("design_schedule", scheduleKey, cursor);
            } else {
                save("design_schedule", scheduleKey, cursor);
            }
            return true;
        });
    }

    public Instant nextScheduledAt(JobKey jobKey) {
        return required(read("design_schedule", key(jobKey.application(), jobKey.name()), ScheduleCursor.class)).nextFireAt();
    }

    public Optional<JobRun> scanDue(JobKey jobKey, long definitionVersion) {
        return atomic(() -> {
            String scheduleKey = key(jobKey.application(), jobKey.name());
            ScheduleCursor cursor = required(read("design_schedule", scheduleKey, ScheduleCursor.class));
            JobDefinition definition = getJob(jobKey);
            require(cursor.definitionVersion() == definitionVersion && definition.version() == definitionVersion,
                    SchedulerError.STATE_CONFLICT, "扫描使用的定义版本已经变化");
            if (cursor.nextFireAt().isAfter(clock.instant())) {
                return Optional.empty();
            }
            requireNoUnsafeExecution(jobKey);
            Instant scheduledAt = cursor.nextFireAt();
            Instant next = nextFire(cursor.expression(), ZoneId.of(cursor.zone()), scheduledAt);
            save("design_schedule", scheduleKey, new ScheduleCursor(definitionVersion, cursor.expression(), cursor.zone(), next));
            return Optional.of(createRun(definition, scheduledAt, null));
        });
    }

    private JobRun createRun(JobDefinition definition, Instant scheduledAt, @Nullable String parameters) {
        JobSpec configured = definition.spec();
        String effectiveParameters = parameters == null ? configured.parameters() : parameters;
        JobSpec snapshot = new JobSpec(configured.handlerKey(), effectiveParameters, configured.sharding(), configured.recoveryPolicy());
        JobRun run = new JobRun(newId(), definition.key(), definition.version(), snapshot, scheduledAt, RunState.OPEN, false);
        insert("design_run", run.runId(), run);
        int count = snapshot.sharding().count();
        for (int index = 0; index < count; index++) {
            String parameter = snapshot.sharding().parameters().get(index);
            JobShard shard = new JobShard(newId(), run.runId(), index, count, parameter, ShardState.READY, null, 0, clock.instant());
            insert("design_shard", shard.shardId(), shard);
        }
        return run;
    }

    private Instant nextFire(String expression, ZoneId zone, Instant after) {
        ZonedDateTime next = CronExpression.parse(expression).next(after.atZone(zone));
        require(next != null, SchedulerError.STATE_CONFLICT, "计划没有下一个触发时间");
        return Objects.requireNonNull(next).toInstant();
    }

    public List<ExecutionAssignment> claim(String application, String workerId, Map<String, HandlerCapability> handlers, int capacity) {
        require(capacity > 0, SchedulerError.STATE_CONFLICT, "领取容量必须为正数");
        Map<String, HandlerCapability> capabilities = Map.copyOf(handlers);
        return atomic(() -> {
            List<ExecutionAssignment> result = new ArrayList<>();
            for (JobShard shard : all("design_shard", JobShard.class)) {
                if (result.size() == capacity) {
                    break;
                }
                if (shard.state() != ShardState.READY || shard.availableAt().isAfter(clock.instant())) {
                    continue;
                }
                JobRun run = getRun(shard.runId());
                if (!run.jobKey().application().equals(application)) {
                    continue;
                }
                String handlerKey = run.snapshot().handlerKey();
                HandlerCapability local = capabilities.get(handlerKey);
                HandlerCapability declared = read("design_capability", key(run.jobKey().application(), handlerKey), HandlerCapability.class);
                boolean capable = local != null && declared != null && declared.permits(local)
                        && local.supports(run.snapshot().recoveryPolicy().mode());
                if (!capable || run.cancelRequested() || run.state() != RunState.OPEN) {
                    continue;
                }
                Instant expiresAt = clock.instant().plusSeconds(30);
                int number = shardAttempts(shard.shardId()).size() + 1;
                ExecutionAttempt attempt = new ExecutionAttempt(newId(), run.runId(), shard.shardId(), workerId, number,
                        AttemptState.ACTIVE, expiresAt, false, false, null, false, null);
                insert("design_attempt", attempt.attemptId(), attempt);
                insert("design_attempt_capability", attempt.attemptId(), local);
                saveShard(shard, ShardState.CLAIMED, attempt.attemptId());
                JobContext context = new JobContext(run.jobKey(), run.runId(), shard.shardId(), shard.index(), shard.count(), shard.shardParameter(),
                        attempt.attemptId(), number, run.scheduledAt());
                result.add(new ExecutionAssignment(context, workerId, run.snapshot().handlerKey(), run.snapshot().parameters(), expiresAt));
            }
            return List.copyOf(result);
        });
    }

    /**
     * 测试 Worker 的执行路径：前置校验、解码、业务调用和回报；调用者不传目标状态。
     */
    public <P> void execute(ExecutionAssignment assignment, HandlerBinding<P> binding) {
        if (!startExecution(assignment, binding)) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "本地处理器绑定不兼容，执行尚未开始");
        }
        WindJobExecution execution = new LocalExecution(assignment);
        ExecutionOutcome outcome = ExecutionOutcome.SUCCEEDED;
        boolean retryable = false;
        String detail = null;
        try {
            execution.checkActive();
            P parameters;
            try {
                parameters = binding.decoder().apply(assignment.parameters());
            } catch (JobStoppedException | ControlFailureException controlFailure) {
                throw controlFailure;
            } catch (WindJobFailureException businessFailure) {
                throw businessFailure;
            } catch (IllegalArgumentException | DateTimeParseException invalidParameters) {
                throw new WindJobFailureException(Kind.NON_RETRYABLE, "参数解码失败", invalidParameters);
            }
            execution.checkActive();
            binding.handler().execute(parameters, execution);
        } catch (JobStoppedException stopped) {
            outcome = ExecutionOutcome.STOPPED;
            detail = stopped.getMessage();
        } catch (WindJobFailureException failure) {
            if (failure.getKind() == Kind.UNCONFIRMED) {
                outcome = ExecutionOutcome.UNCONFIRMED;
                detail = "业务结果未确认";
            } else {
                outcome = ExecutionOutcome.FAILED;
                detail = "业务失败不可重试";
            }
        } catch (ControlFailureException controlFailure) {
            throw controlFailure.failure;
        } catch (Exception failure) {
            outcome = ExecutionOutcome.FAILED;
            retryable = true;
            detail = "业务执行失败";
        }
        report(assignment, outcome, detail, retryable);
    }

    private boolean startExecution(ExecutionAssignment assignment, HandlerBinding<?> binding) {
        return atomic(() -> {
            ExecutionAttempt attempt = requireActive(assignment);
            JobRun run = getRun(attempt.runId());
            JobShard shard = required(read("design_shard", attempt.shardId(), JobShard.class));
            JobContext expected = new JobContext(run.jobKey(), run.runId(), shard.shardId(), shard.index(), shard.count(),
                    shard.shardParameter(), attempt.attemptId(), attempt.number(), run.scheduledAt());
            require(expected.equals(assignment.context()), SchedulerError.STATE_CONFLICT, "执行上下文与授权事实不匹配");
            require(assignment.handlerKey().equals(run.snapshot().handlerKey()), SchedulerError.STATE_CONFLICT, "处理器身份不匹配");
            require(assignment.parameters().equals(run.snapshot().parameters()), SchedulerError.STATE_CONFLICT, "运行参数不匹配");
            require(!attempt.started(), SchedulerError.STATE_CONFLICT, "本次授权已进入执行");
            HandlerCapability claimed = required(read("design_attempt_capability", attempt.attemptId(), HandlerCapability.class));
            boolean compatible = binding.handlerKey().equals(run.snapshot().handlerKey()) && binding.capability().equals(claimed)
                    && binding.capability().supports(run.snapshot().recoveryPolicy().mode());
            if (!compatible) {
                ExecutionAttempt rejected = new ExecutionAttempt(attempt.attemptId(), attempt.runId(), attempt.shardId(), attempt.workerId(), attempt.number(),
                        AttemptState.REJECTED, attempt.expiresAt(), attempt.yieldRequested(), false, null, false, "本地处理器绑定不兼容，未开始执行");
                save("design_attempt", attempt.attemptId(), rejected);
                ShardState next = ShardState.READY;
                if (run.cancelRequested()) {
                    next = ExecutionTransitions.afterCancellation(run, hasUnresolvedHistory(shard.shardId()));
                }
                saveShard(shard, next, null);
                closeIfComplete(run.runId());
                return false;
            }
            ExecutionAttempt started = new ExecutionAttempt(attempt.attemptId(), attempt.runId(), attempt.shardId(), attempt.workerId(), attempt.number(),
                    attempt.state(), attempt.expiresAt(), attempt.yieldRequested(), true, attempt.reportedOutcome(), attempt.retryable(), attempt.detail());
            save("design_attempt", attempt.attemptId(), started);
            return true;
        });
    }

    public JobRun cancelRun(String runId) {
        return atomic(() -> {
            JobRun run = getRun(runId);
            if (run.state() != RunState.OPEN) {
                return run;
            }
            JobRun cancelled = new JobRun(runId, run.jobKey(), run.definitionVersion(), run.snapshot(), run.scheduledAt(), run.state(), true);
            save("design_run", runId, cancelled);
            for (JobShard shard : shards(runId)) {
                if (shard.state() == ShardState.READY) {
                    saveShard(shard, ExecutionTransitions.afterCancellation(cancelled, hasUnresolvedHistory(shard.shardId())), null);
                }
            }
            return closeIfComplete(runId);
        });
    }

    public JobDefinition getJob(JobKey jobKey) {
        return required(read("design_job", key(jobKey.application(), jobKey.name()), JobDefinition.class));
    }

    public JobRun getRun(String runId) {
        return required(read("design_run", runId, JobRun.class));
    }

    public List<JobShard> shards(String runId) {
        return all("design_shard", JobShard.class).stream().filter(value -> value.runId().equals(runId))
                .sorted(Comparator.comparingInt(JobShard::index)).toList();
    }

    public List<ExecutionAttempt> attempts(String runId) {
        return all("design_attempt", ExecutionAttempt.class).stream().filter(value -> value.runId().equals(runId))
                .sorted(Comparator.comparing(ExecutionAttempt::shardId).thenComparingInt(ExecutionAttempt::number)).toList();
    }

    /**
     * Worker 只报告事实；当前取消、让出、历史不确定性和预算在提交边界统一裁决。
     */
    public void report(ExecutionAssignment assignment, ExecutionOutcome outcome, @Nullable String detail, boolean retryable) {
        require(!retryable || outcome == ExecutionOutcome.FAILED, SchedulerError.STATE_CONFLICT, "只有失败回报可以指定可重试");
        atomic(() -> {
            ExecutionAttempt previous = required(read("design_attempt", assignment.context().attemptId(), ExecutionAttempt.class));
            require(previous.workerId().equals(assignment.workerId()), SchedulerError.EXECUTION_EXPIRED, "执行者不匹配");
            if (previous.reportedOutcome() != null) {
                boolean sameContent = previous.reportedOutcome() == outcome && previous.retryable() == retryable
                        && Objects.equals(previous.detail(), detail);
                require(sameContent, SchedulerError.REQUEST_CONFLICT, "同一尝试的回报内容不能改变");
                return true;
            }
            ExecutionAttempt current = requireActive(assignment);
            JobShard shard = required(read("design_shard", current.shardId(), JobShard.class));
            JobRun run = getRun(current.runId());
            Transition transition = ExecutionTransitions.afterReport(run, shard, current, outcome, retryable, hasUnresolvedHistory(shard.shardId()), clock.instant());
            applyTransition(current, shard, transition, outcome, retryable, detail);
            closeIfComplete(current.runId());
            return true;
        });
    }

    /**
     * 正常让出只是请求；收到实际退出回报以前，当前授权仍然占有分片。
     */
    public void requestYield(ExecutionAssignment assignment) {
        atomic(() -> {
            ExecutionAttempt attempt = requireActive(assignment);
            HandlerCapability capability = required(read("design_attempt_capability", attempt.attemptId(), HandlerCapability.class));
            require(capability.yieldAllowed(), SchedulerError.STATE_CONFLICT, "处理器未声明安全让出");
            ExecutionAttempt requested = new ExecutionAttempt(attempt.attemptId(), attempt.runId(), attempt.shardId(), attempt.workerId(), attempt.number(),
                    attempt.state(), attempt.expiresAt(), true, attempt.started(), attempt.reportedOutcome(), attempt.retryable(), attempt.detail());
            save("design_attempt", attempt.attemptId(), requested);
            return true;
        });
    }

    /**
     * 按存储时间恢复失效授权；重复扫描不重复扣预算，也不改变旧执行的未知事实。
     */
    public int recoverExpired() {
        return atomic(() -> {
            int recovered = 0;
            Instant now = clock.instant();
            for (ExecutionAttempt attempt : all("design_attempt", ExecutionAttempt.class)) {
                if (attempt.state() != AttemptState.ACTIVE || attempt.expiresAt().isAfter(now)) {
                    continue;
                }
                JobShard shard = required(read("design_shard", attempt.shardId(), JobShard.class));
                if (!attempt.attemptId().equals(shard.currentAttemptId())) {
                    continue;
                }
                Transition transition = ExecutionTransitions.afterExpiry(getRun(attempt.runId()), shard, now);
                applyTransition(attempt, shard, transition, null, false, "执行授权到期，业务结果未确认");
                closeIfComplete(attempt.runId());
                recovered++;
            }
            return recovered;
        });
    }

    private void applyTransition(ExecutionAttempt attempt, JobShard shard, Transition transition, @Nullable ExecutionOutcome outcome,
                                 boolean retryable, @Nullable String detail) {
        ExecutionAttempt completed = new ExecutionAttempt(attempt.attemptId(), attempt.runId(), attempt.shardId(), attempt.workerId(), attempt.number(),
                transition.attemptState(), attempt.expiresAt(), attempt.yieldRequested(), attempt.started(), outcome, retryable, detail);
        save("design_attempt", attempt.attemptId(), completed);
        JobShard updated = new JobShard(shard.shardId(), shard.runId(), shard.index(), shard.count(), shard.shardParameter(),
                transition.shardState(), null, transition.retries(), transition.availableAt());
        save("design_shard", shard.shardId(), updated);
    }

    private JobRun closeIfComplete(String runId) {
        JobRun run = getRun(runId);
        List<ShardState> states = shards(runId).stream().map(JobShard::state).toList();
        RunState nextState = RunState.aggregate(states);
        JobRun updated = new JobRun(runId, run.jobKey(), run.definitionVersion(), run.snapshot(), run.scheduledAt(), nextState, run.cancelRequested());
        save("design_run", runId, updated);
        return updated;
    }

    private ExecutionAttempt requireActive(ExecutionAssignment assignment) {
        ExecutionAttempt attempt = required(read("design_attempt", assignment.context().attemptId(), ExecutionAttempt.class));
        JobShard shard = required(read("design_shard", attempt.shardId(), JobShard.class));
        boolean active = attempt.state() == AttemptState.ACTIVE;
        boolean ownerMatches = attempt.workerId().equals(assignment.workerId());
        boolean current = attempt.attemptId().equals(shard.currentAttemptId());
        boolean validTime = attempt.expiresAt().isAfter(clock.instant());
        require(active && ownerMatches && current && validTime, SchedulerError.EXECUTION_EXPIRED, "当前授权已经失效");
        return attempt;
    }

    private void saveShard(JobShard shard, ShardState state, @Nullable String attemptId) {
        save("design_shard", shard.shardId(), new JobShard(shard.shardId(), shard.runId(), shard.index(), shard.count(), shard.shardParameter(),
                state, attemptId, shard.retries(), shard.availableAt()));
    }

    private List<ExecutionAttempt> shardAttempts(String shardId) {
        return all("design_attempt", ExecutionAttempt.class).stream().filter(value -> value.shardId().equals(shardId)).toList();
    }

    private boolean hasUnresolvedHistory(String shardId) {
        return shardAttempts(shardId).stream().anyMatch(this::isUnresolved);
    }

    private boolean isUnresolved(ExecutionAttempt attempt) {
        return attempt.state() == AttemptState.EXPIRED || attempt.state() == AttemptState.UNCONFIRMED;
    }

    private void requireNoUnsafeExecution(JobKey jobKey) {
        for (JobRun previous : all("design_run", JobRun.class)) {
            if (!previous.jobKey().equals(jobKey) || previous.snapshot().recoveryPolicy().mode() == RecoveryMode.INCLUDING_UNCONFIRMED) {
                continue;
            }
            for (ExecutionAttempt attempt : attempts(previous.runId())) {
                boolean expiredBeforeScan = attempt.state() == AttemptState.ACTIVE && !attempt.expiresAt().isAfter(clock.instant());
                require(!isUnresolved(attempt) && !expiredBeforeScan, SchedulerError.STATE_CONFLICT, "旧执行尚未核实，不能开始新运行");
            }
        }
    }

    private <T> T atomic(Supplier<T> operation) {
        return Objects.requireNonNull(transaction.execute(status -> {
            jdbc.queryForObject("SELECT id FROM simulation_lock WHERE id = 1 FOR UPDATE", Integer.class);
            return operation.get();
        }));
    }

    private void insert(String kind, String key, Object value) {
        jdbc.update("INSERT INTO simulation_record (record_kind, record_key, record_value) VALUES (?, ?, ?)", kind, key, mapper.writeValueAsString(value));
    }

    private void save(String kind, String key, Object value) {
        int changed = jdbc.update("UPDATE simulation_record SET record_value = ? WHERE record_kind = ? AND record_key = ?", mapper.writeValueAsString(value), kind, key);
        require(changed == 1, SchedulerError.NOT_FOUND, "待修改的事实不存在");
    }

    private <T> @Nullable T read(String kind, String key, Class<T> type) {
        List<String> rows = jdbc.queryForList("SELECT record_value FROM simulation_record WHERE record_kind = ? AND record_key = ?", String.class, kind, key);
        if (rows.isEmpty()) {
            return null;
        }
        return mapper.readValue(rows.getFirst(), type);
    }

    private <T> List<T> all(String kind, Class<T> type) {
        return jdbc.queryForList("SELECT record_value FROM simulation_record WHERE record_kind = ? ORDER BY record_key", String.class, kind)
                .stream().map(value -> mapper.readValue(value, type)).toList();
    }

    private static <T> T required(@Nullable T value) {
        if (value == null) {
            throw new SchedulerException(SchedulerError.NOT_FOUND, "指定对象不存在");
        }
        return value;
    }

    private static void require(boolean valid, SchedulerError error, String message) {
        if (!valid) {
            throw new SchedulerException(error, message);
        }
    }

    private static String newId() {
        return UUID.randomUUID().toString();
    }

    private static String key(String... parts) {
        StringBuilder key = new StringBuilder();
        for (String part : parts) {
            key.append(part.length()).append(':').append(part);
        }
        return key.toString();
    }

    private record TriggerReceipt(@Nullable String parameters, String runId) {
    }

    private record ScheduleCursor(long definitionVersion, String expression, String zone, Instant nextFireAt) {
    }

    /**
     * 仅用于区分运行时控制读取失败和业务自己抛出的异常。
     */
    private static final class ControlFailureException extends RuntimeException {

        private static final long serialVersionUID = 1L;

        private final SchedulerException failure;

        private ControlFailureException(SchedulerException failure) {
            super(failure);
            this.failure = failure;
        }
    }

    private final class LocalExecution implements WindJobExecution {

        private final ExecutionAssignment assignment;

        private LocalExecution(ExecutionAssignment assignment) {
            this.assignment = assignment;
        }

        @Override
        public JobContext context() {
            return assignment.context();
        }

        @Override
        public boolean isStopRequested() {
            try {
                ExecutionAttempt attempt = requireActive(assignment);
                return getRun(assignment.context().runId()).cancelRequested() || attempt.yieldRequested();
            } catch (SchedulerException failure) {
                throw new ControlFailureException(failure);
            } catch (DataAccessException unavailable) {
                throw new ControlFailureException(new SchedulerException(SchedulerError.UNAVAILABLE, "无法确认执行授权和停止请求", unavailable));
            }
        }
    }
}
