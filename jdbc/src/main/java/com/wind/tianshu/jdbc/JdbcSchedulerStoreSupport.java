package com.wind.tianshu.jdbc;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.RunTriggerType;
import com.wind.tianshu.enums.WorkItemResolutionAction;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.spi.model.WorkContext;
import com.wind.tianshu.support.ExecutionTransitions;
import com.wind.tianshu.support.RerunTransitions;
import com.wind.tianshu.support.ExecutionInputLimits;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobRunRerun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.WorkItemResolution;
import com.wind.tianshu.model.Shard;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.WorkerStatus;
import com.wind.tianshu.model.WorkerObservation;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.JobSchedule;
import com.wind.tianshu.model.JobConfigurationChange;
import com.wind.tianshu.model.JobStateChange;
import com.wind.tianshu.model.JobRunCancellation;
import com.wind.tianshu.model.request.ChangeJobStateRequest;
import com.wind.tianshu.model.request.CancelJobRunRequest;
import com.wind.tianshu.model.request.UpdateJobRequest;
import com.wind.tianshu.spi.ScheduleCalculator;
import com.wind.tianshu.support.ScheduleTransitions;
import com.wind.tianshu.support.ScheduleTransitions.Fire;
import com.wind.tianshu.model.JobContext;
import com.wind.tianshu.model.query.JobRunQuery;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.model.request.RerunJobRequest;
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
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

import static com.wind.tianshu.jdbc.JdbcFacts.identity;

/**
 * 内嵌与共享 JDBC 的同一套关系操作及调度规则；事务和资源生命周期由包内数据库边界负责。
 * 本类型不单独暴露为接入入口，不复制 core 的执行与计划状态规则。
 *
 * @author wuxp
 * @since 2026-11-10
 */
@NullMarked
abstract class JdbcSchedulerStoreSupport implements SchedulerStore, AutoCloseable {

    private static final int CLAIM_PAGE_SIZE = 128;

    /** JDBC 适配使用标准 UUID 文本生成尝试标识。 */
    private static final int ATTEMPT_ID_BYTES = 36;

    private final JdbcStoreDatabase database;

    private final JdbcFacts facts;

    private final ScheduleCalculator scheduleCalculator;

    JdbcSchedulerStoreSupport(JdbcStoreDatabase database, JsonMapper mapper, ScheduleCalculator calculator) {
        this.database = database;
        this.facts = new JdbcFacts(database.jdbc(), mapper);
        this.scheduleCalculator = calculator;
    }

    /** 等待本实例在途操作退出，再释放其持有的资源；不改变调度事实。 */
    @Override
    public void close() {
        database.close();
    }

    @Override
    public JobDefinition createJob(JobKey key, JobSpec spec, JobDefinitionState initialState) {
        return createJobInternal(key, spec.handlerKey(), spec.parameters(), spec.executionPolicy(), initialState, spec.sharding(), spec.schedule());
    }

    @Override
    public JobDefinition updateJob(UpdateJobRequest request) {
        return atomic(() -> {
            database.lockJob(request.jobKey());
            identity(request.requestId());
            jobKey(request.jobKey());
            identity(request.spec().handlerKey());
            identity(request.operatorId());
            String receiptKey = key(request.jobKey().application(), request.jobKey().name(), request.requestId());
            JobConfigurationChange receipt = facts.receipt("job_change", receiptKey, JobConfigurationChange.class);
            if (receipt != null) {
                requireSameRequest(receipt.request(), request);
                return receipt.after();
            }
            JobDefinition before = required(findJob(request.jobKey()));
            requireState(before.version() == request.expectedVersion(), "定义版本已变化");
            requireState(before.state() != JobDefinitionState.RETIRED, "退役定义不能修改");
            requireState(before.sharding() != null, "旧任意工作定义不能隐式转成固定分片");
            JobSpec spec = request.spec();
            identity(spec.handlerKey());
            HandlerCapability capability = facts.handler(before.key().application(), spec.handlerKey());
            requireConfiguredCapability(spec.executionPolicy(), capability);
            ExecutionInputLimits.validate(before.key(), spec.handlerKey(), spec.parameters(), spec.sharding(), capability);
            Instant now = database.now();
            validateSchedule(spec.schedule(), now);
            JobDefinition after = new JobDefinition(before.key(), spec.handlerKey(), spec.parameters(), spec.executionPolicy(), before.state(),
                    before.version() + 1, spec.sharding(), capability, spec.schedule());
            facts.saveJob(after);
            resetSchedule(after, now);
            facts.insertReceipt("job_change", receiptKey, jobKey(before.key()), after.version(), new JobConfigurationChange(request, before, after, now));
            return after;
        });
    }

    @Override
    public List<JobDefinition> queryJobs(String application, @Nullable String afterName, int limit) {
        return atomic(() -> {
            requireState(limit > 0, "分页参数不合法");
            return List.copyOf(facts.jdbc.query("SELECT " + JdbcFacts.JOB_COLUMNS + " FROM t_tianshu_job WHERE application=? AND job_name>? ORDER BY job_name LIMIT ?",
                    facts.jobRow, identity(application), cursor(afterName), limit));
        });
    }

    @Override
    public List<JobConfigurationChange> queryJobChanges(JobKey key, long afterVersion, int limit) {
        return atomic(() -> history("job_change", jobKey(key), afterVersion, limit, JobConfigurationChange.class));
    }

    @Override
    public List<JobDefinition> queryDueJobs(@Nullable JobKey afterKey, int limit) {
        return atomic(() -> {
            requireState(limit > 0, "计划扫描分页必须为正数");
            Instant now = database.now();
            byte[] app = new byte[0];
            byte[] name = new byte[0];
            if (afterKey != null) {
                app = identity(afterKey.application());
                name = identity(afterKey.name());
            }
            return List.copyOf(facts.jdbc.query("SELECT " + JdbcFacts.JOB_COLUMNS + " FROM t_tianshu_job WHERE state='ENABLED' "
                    + "AND (pending_json IS NOT NULL OR next_second<? OR (next_second=? AND next_nano<=?)) "
                    + "AND (application>? OR (application=? AND job_name>?)) ORDER BY application,job_name LIMIT ?",
                    facts.jobRow, now.getEpochSecond(), now.getEpochSecond(), now.getNano(), app, app, name, limit));
        });
    }

    @Override
    public @Nullable JobRun acceptScheduledRun(JobKey key, long expectedVersion) {
        return atomic(() -> {
            database.lockJob(key);
            JobDefinition job = required(findJob(key));
            requireState(job.version() == expectedVersion, "定义版本已变化");
            if (job.schedule() == null || job.state() != JobDefinitionState.ENABLED) {
                return null;
            }
            Instant nextAt = required(facts.nextAt(key));
            Fire pending = facts.pending(key);
            Instant now = database.now();
            boolean capabilityMissing = facts.handler(key.application(), job.handlerKey()) == null;
            boolean blocked = capabilityMissing || hasUnfinishedRun(key, null);
            var decision = ScheduleTransitions.advance(job.schedule(), nextAt, pending, now, blocked, scheduleCalculator);
            facts.schedule(key, decision.nextFireAt(), decision.pending());
            Fire fire = decision.dispatch();
            if (fire == null) {
                return null;
            }
            String identity = key(key.application(), key.name(), Long.toString(job.version()), fire.scheduledAt().toString());
            String previous = facts.receipt("scheduled_trigger", identity, String.class);
            if (previous != null) {
                return required(findRun(previous));
            }
            JobRun run = createShardRun(job, "schedule:" + job.version() + ":" + fire.scheduledAt(), fire.scheduledAt(), job.parameters(), now, fire.trigger());
            facts.insertReceipt("scheduled_trigger", identity, "", 0, run.runId());
            return run;
        });
    }

    @Override
    public void reportWorkerStatus(WorkerStatus status) {
        atomic(() -> {
            database.lockWorker(status.application(), status.workerId());
            status.handlerCapabilities().forEach((handler, capability) -> {
                identity(handler);
                identity(capability.contractId());
            });
            WorkerStatus previous = facts.worker(status.application(), status.workerId());
            if (previous != null) {
                if (status.sequence() < previous.sequence()) {
                    return true;
                }
                if (status.sequence() == previous.sequence()) {
                    requireSameRequest(previous, status);
                    return true;
                }
                requireState(previous.phase().allows(status.phase()), "实例阶段不能回退或复活");
            }
            facts.putWorker(status, database.now(), previous != null);
            return true;
        });
    }

    @Override
    public List<WorkerObservation> queryWorkers(String application, @Nullable String afterWorkerId, int limit) {
        return atomic(() -> {
            requireState(!application.isBlank() && limit > 0, "实例查询参数不合法");
            byte[] after = new byte[0];
            if (afterWorkerId != null) {
                after = identity(afterWorkerId, 512);
            }
            return List.copyOf(facts.jdbc.query("SELECT status,observed_second,observed_nano FROM t_tianshu_worker WHERE application=? AND worker_id>? ORDER BY worker_id LIMIT ?",
                    (rs, row) -> new WorkerObservation(facts.read(rs.getString(1), WorkerStatus.class),
                            Instant.ofEpochSecond(rs.getLong(2), rs.getInt(3)), database.now()), identity(application), after, limit));
        });
    }

    @Override
    public void declareHandler(String application, String handlerKey, HandlerCapability capability) {
        atomic(() -> {
            identity(capability.contractId());
            HandlerCapability previous = facts.handler(application, handlerKey);
            if (previous == null) {
                facts.insertHandler(application, handlerKey, capability);
            } else {
                requireSameRequest(previous, capability);
            }
            return true;
        });
    }

    @Override
    public JobDefinition createJob(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy, JobDefinitionState initialState) {
        return createJobInternal(key, handlerKey, parameters, executionPolicy, initialState, null, null);
    }

    @Override
    public JobDefinition createJob(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy, JobDefinitionState initialState, Sharding sharding) {
        return createJobInternal(key, handlerKey, parameters, executionPolicy, initialState, sharding, null);
    }

    private JobDefinition createJobInternal(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy, JobDefinitionState initialState,
                                             @Nullable Sharding sharding, @Nullable JobSchedule schedule) {
        return atomic(() -> {
            database.lockJob(key);
            identity(key.application());
            identity(key.name());
            identity(handlerKey);
            requireState(initialState != JobDefinitionState.RETIRED, "不能直接创建退役定义");
            JobDefinition previous = findJob(key);
            if (previous != null) {
                boolean sameHandler = previous.handlerKey().equals(handlerKey);
                boolean sameParameters = previous.parameters().equals(parameters);
                boolean samePolicy = previous.executionPolicy().equals(executionPolicy);
                boolean sameState = previous.state() == initialState;
                if (!sameHandler || !sameParameters || !samePolicy || !sameState || !Objects.equals(previous.sharding(), sharding) || !Objects.equals(previous.schedule(), schedule)) {
                    throw new SchedulerException(SchedulerError.REQUEST_CONFLICT, "任务身份已存在且定义内容不同");
                }
                return previous;
            }
            HandlerCapability capability = facts.handler(key.application(), handlerKey);
            requireConfiguredCapability(executionPolicy, capability);
            if (sharding != null) {
                ExecutionInputLimits.validate(key, handlerKey, parameters, sharding, capability);
            }
            Instant now = database.now();
            validateSchedule(schedule, now);
            JobDefinition proposed = new JobDefinition(key, handlerKey, parameters, executionPolicy, initialState, 1L, sharding, capability, schedule);
            facts.insertJob(proposed);
            resetSchedule(proposed, now);
            return proposed;
        });
    }

    @Override
    public JobDefinition changeJobState(JobKey jobKey, long expectedVersion, JobDefinitionState nextState) {
        return atomic(() -> {
            database.lockJob(jobKey);
            JobDefinition job = required(findJob(jobKey));
            requireState(job.version() == expectedVersion, "定义版本已变化");
            return changeJobStateInTransaction(job, nextState, database.now());
        });
    }

    @Override
    public JobDefinition changeJobState(ChangeJobStateRequest request) {
        return atomic(() -> {
            database.lockJob(request.jobKey());
            String target = jobKey(request.jobKey());
            identity(request.requestId());
            identity(request.operatorId());
            String receiptKey = key(request.jobKey().application(), request.jobKey().name(), request.requestId());
            JobStateChange previous = facts.receipt("job_state_change", receiptKey, JobStateChange.class);
            if (previous != null) {
                requireSameRequest(previous.request(), request);
                return previous.after();
            }
            JobDefinition before = required(findJob(request.jobKey()));
            requireState(before.version() == request.expectedVersion(), "定义版本已变化");
            Instant now = database.now();
            JobDefinition after = changeJobStateInTransaction(before, request.nextState(), now);
            long sequence = nextControlSequence("job_state_change", target);
            facts.insertReceipt("job_state_change", receiptKey, target, sequence,
                    new JobStateChange(sequence, request, before, after, now));
            return after;
        });
    }

    @Override
    public List<JobStateChange> queryJobStateChanges(JobKey key, long afterSequence, int limit) {
        return atomic(() -> history("job_state_change", jobKey(key), afterSequence, limit, JobStateChange.class));
    }

    private JobDefinition changeJobStateInTransaction(JobDefinition before, JobDefinitionState nextState, Instant now) {
        if (before.state() == nextState) {
            return before;
        }
        requireState(before.state() != JobDefinitionState.RETIRED, "退役定义不能恢复");
        JobDefinition after = new JobDefinition(before.key(), before.handlerKey(), before.parameters(), before.executionPolicy(),
                nextState, before.version() + 1, before.sharding(), before.handlerCapability(), before.schedule());
        facts.saveJob(after);
        resetSchedule(after, now);
        return after;
    }

    @Override
    public JobRun acceptRun(AcceptJobRunRequest request) {
        return atomic(() -> {
            database.lockJob(request.definition().key());
            JobKey key = request.definition().key();
            jobKey(key);
            identity(request.triggerId());
            String triggerKey = key(key.application(), key.name(), request.triggerId());
            String previousRunId = facts.receipt("trigger", triggerKey, String.class);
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
            requireState(!exists("SELECT COUNT(*) FROM t_tianshu_run WHERE application=? AND job_name=? AND state='OPEN'", identity(key.application()), identity(key.name())),
                    "任务已有未结束运行");
            JobRun run = new JobRun(UUID.randomUUID().toString(), key, current.version(), current.handlerKey(),
                    current.parameters(), current.executionPolicy(), request.triggerId(), request.scheduledAt(), database.now(), JobRunState.OPEN, null, 1L, null, capability);
            facts.insertRun(run);
            for (JobWorkInput input : request.workItems()) {
                JobWorkItem work = new JobWorkItem(UUID.randomUUID().toString(), run.runId(), input.workKey(), input.parameters(),
                        JobWorkItemState.READY, null, false, database.now(), 1L);
                facts.insertWork(work);
            }
            facts.insertReceipt("trigger", triggerKey, "", 0, run.runId());
            return run;
        });
    }

    @Override
    public JobRun acceptShardRun(JobKey jobKey, long expectedVersion, String triggerId, Instant scheduledAt, @Nullable String parameters) {
        return atomic(() -> {
            database.lockJob(jobKey);
            jobKey(jobKey);
            identity(triggerId);
            String triggerKey = key(jobKey.application(), jobKey.name(), triggerId);
            String previousRunId = facts.receipt("trigger", triggerKey, String.class);
            if (previousRunId != null) {
                JobRun previous = required(findRun(previousRunId));
                requireState(previous.sharding() != null, "触发身份已用于旧工作运行");
                ShardTrigger receipt = required(facts.receipt("shard_trigger", triggerKey, ShardTrigger.class));
                if (!Objects.equals(receipt.parameters(), parameters)) {
                    throw new SchedulerException(SchedulerError.REQUEST_CONFLICT, "触发请求内容已变化");
                }
                return previous;
            }
            JobDefinition current = required(findJob(jobKey));
            requireState(current.version() == expectedVersion && current.state() == JobDefinitionState.ENABLED, "定义版本或状态已变化");
            String effective = parameters == null ? current.parameters() : parameters;
            JobRun run = createShardRun(current, triggerId, scheduledAt, effective, database.now(), RunTriggerType.MANUAL);
            facts.insertReceipt("trigger", triggerKey, "", 0, run.runId());
            facts.insertReceipt("shard_trigger", triggerKey, "", 0, new ShardTrigger(expectedVersion, scheduledAt, parameters));
            return run;
        });
    }

    @Override
    public JobRun acceptRerun(RerunJobRequest request) {
        return atomic(() -> {
            database.lockJob(request.jobKey());
            jobKey(request.jobKey());
            identity(request.sourceRunId());
            identity(request.requestId());
            identity(request.operatorId());
            String requestKey = key(request.jobKey().application(), request.jobKey().name(), request.requestId());
            JobRunRerun previous = facts.receipt("rerun", requestKey, JobRunRerun.class);
            if (previous != null) {
                requireSameRequest(previous.request(), request);
                return previous.run();
            }
            JobDefinition current = required(findJob(request.jobKey()));
            JobRun source = required(findRun(request.sourceRunId()));
            HandlerCapability declared = facts.handler(source.jobKey().application(), source.handlerKey());
            RerunTransitions.validateSource(request, current, source, declared);
            requireState(!hasUnfinishedRun(request.jobKey(), null), "任务还有未收尾运行、授权或旧协议风险");
            Map<Integer, JobWorkItem> selected = new HashMap<>();
            for (JobWorkItem work : works(source.runId())) {
                if (work.shard() != null && request.sourceShardVersions().containsKey(work.shard().index())) {
                    RerunTransitions.validateWork(source, work, request.sourceShardVersions().get(work.shard().index()), recentResolutions(work));
                    requireState(attempts(work.workItemId()).stream().noneMatch(JdbcSchedulerStoreSupport::hasAuthorization), "来源分片仍有活动授权");
                    requireState(selected.putIfAbsent(work.shard().index(), work) == null, "来源运行包含重复片号");
                }
            }
            requireState(selected.size() == request.sourceShardVersions().size(), "来源分片不存在");
            Instant acceptedAt = database.now();
            String runId = UUID.randomUUID().toString();
            JobRun rerun = new JobRun(runId, source.jobKey(), source.definitionVersion(), source.handlerKey(),
                    source.parameters(), source.executionPolicy(), "rerun:" + runId, source.scheduledAt(), acceptedAt,
                    JobRunState.OPEN, null, 1L, source.sharding(), source.handlerCapability(), source.schedule(), RunTriggerType.RERUN, source.runId());
            facts.insertRun(rerun);
            for (JobWorkItem sourceWork : selected.values()) {
                JobWorkItem work = new JobWorkItem(UUID.randomUUID().toString(), rerun.runId(), sourceWork.workKey(), sourceWork.parameters(),
                        JobWorkItemState.READY, null, false, acceptedAt, 1L, sourceWork.shard());
                facts.insertWork(work);
            }
            facts.insertReceipt("rerun", requestKey, rerun.runId(), rerun.version(), new JobRunRerun(request, rerun, acceptedAt));
            return rerun;
        });
    }

    @Override
    public @Nullable JobRunRerun findRunRerun(String runId) {
        return atomic(() -> facts.jdbc.query("SELECT receipt FROM t_tianshu_request WHERE operation='rerun' AND target_key=? ORDER BY result_version LIMIT 1",
                (rs, row) -> facts.read(rs.getString(1), JobRunRerun.class), identity(runId)).stream().findFirst().orElse(null));
    }

    private JobRun createShardRun(JobDefinition current, String triggerId, Instant scheduledAt, String parameters, Instant now, RunTriggerType trigger) {
        requireState(!hasUnfinishedRun(current.key(), null), "任务还有未收尾运行、授权或旧协议风险");
        HandlerCapability capability = capabilityForNewRun(current);
        requireState(capability != null, "正式分片受理前必须声明处理器能力");
        Sharding sharding = required(current.sharding());
        ExecutionInputLimits.validate(current.key(), current.handlerKey(), parameters, sharding, capability);
        JobRun run = new JobRun(UUID.randomUUID().toString(), current.key(), current.version(), current.handlerKey(), parameters,
                current.executionPolicy(), triggerId, scheduledAt, now, JobRunState.OPEN, null, 1L, sharding, capability, current.schedule(), trigger);
        facts.insertRun(run);
        for (int index = 0; index < sharding.count(); index++) {
            JobWorkItem work = new JobWorkItem(UUID.randomUUID().toString(), run.runId(), Integer.toString(index), parameters,
                    JobWorkItemState.READY, null, false, now, 1L, new Shard(index, sharding.count(), sharding.parameters().get(index)));
            facts.insertWork(work);
        }
        return run;
    }

    private void validateSchedule(@Nullable JobSchedule schedule, Instant now) {
        if (schedule != null) {
            ScheduleTransitions.next(scheduleCalculator, schedule, now);
        }
    }

    private void resetSchedule(JobDefinition job, Instant now) {
        Instant nextAt = null;
        if (job.schedule() != null && job.state() == JobDefinitionState.ENABLED) {
            nextAt = ScheduleTransitions.next(scheduleCalculator, job.schedule(), now);
        }
        facts.schedule(job.key(), nextAt, null);
    }

    @Override
    public List<ExecutionAssignment> claim(ClaimWorkRequest request, Duration leaseDuration) {
        return atomic(() -> claimInternal(request, leaseDuration, false));
    }

    @Override
    public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request, Duration leaseDuration) {
        return atomic(() -> {
            var granted = claimInternal(request, leaseDuration, true);
            Instant now = database.now();
            var assignments = granted.stream().map(assignment -> {
                JobWorkItem work = required(findWorkItem(assignment.context().workItemId()));
                Shard shard = required(work.shard());
                WorkContext old = assignment.context();
                JobContext context = new JobContext(old.jobKey(), old.runId(), work.workItemId(), shard.index(), shard.count(), shard.parameter(), old.attemptId(), old.attemptNumber(), old.scheduledAt());
                var result = new ShardExecutionAssignment(context, assignment.handlerKey(), assignment.parameters(), assignment.leaseExpiresAt(), assignment.deadlineAt(), now,
                        request.handlerCapabilities().get(assignment.handlerKey()));
                requireState(ExecutionInputLimits.supports(result), "原领取输入超过当前资源预算，等待原授权回收");
                return result;
            }).toList();
            int remainingBytes = ExecutionInputLimits.MAX_ASSIGNMENT_TEXT_BYTES;
            for (var assignment : assignments) {
                remainingBytes -= ExecutionInputLimits.assignmentTextBytes(assignment);
                requireState(remainingBytes >= 0, "原领取批次超过当前资源预算，等待原授权回收");
            }
            return assignments;
        });
    }

    private List<ExecutionAssignment> claimInternal(ClaimWorkRequest request, Duration leaseDuration, boolean shards) {
        identity(request.application());
        identity(request.workerId(), 512);
        identity(request.requestId());
        request.handlerKeys().forEach(JdbcFacts::identity);
        request.handlerCapabilities().values().forEach(capability -> identity(capability.contractId()));
        requireState(shards || !request.startGated(), "旧工作协议不支持开始许可");
        String requestKey = key(request.application(), request.workerId(), request.requestId());
        ClaimReceipt previous = facts.receipt("claim", requestKey, ClaimReceipt.class);
        List<String> selectedWorks = prepareClaim(request, shards, requestKey, previous);
        Instant now = database.now();
        if (previous != null) {
            requireSameRequest(previous.request(), request);
            requireState(previous.shards() == shards, "领取身份已用于其他工作类型");
            for (ExecutionAssignment assignment : previous.assignments()) {
                ExecutionAttempt attempt = findAttempt(assignment.context().attemptId());
                JobWorkItem work = findWorkItem(assignment.context().workItemId());
                if (attempt == null || work == null) {
                    throw new SchedulerException(SchedulerError.EXECUTION_EXPIRED, "原领取批次的授权已失效");
                }
                boolean stillOwned = attempt.workItemId().equals(work.workItemId()) && current(request.workerId(), attempt, work);
                boolean currentTimeValid = validTime(attempt, now);
                boolean originalWindowValid = assignment.leaseExpiresAt().isAfter(now) && assignment.deadlineAt().isAfter(now);
                if (!stillOwned || !currentTimeValid || !originalWindowValid) {
                    throw new SchedulerException(SchedulerError.EXECUTION_EXPIRED, "原领取批次的授权已失效");
                }
                JobRun run = required(findRun(work.runId()));
                requireState(!hasBlockingExecution(run, now), "同任务还有未收尾运行、授权或旧协议风险");
                requireState(supportsBinding(run, work, request), "原领取绑定与运行能力不兼容");
            }
            return previous.assignments();
        }
        requirePositive(leaseDuration);
        List<ExecutionAssignment> assignments = new ArrayList<>();
        int remainingBytes = ExecutionInputLimits.MAX_ASSIGNMENT_TEXT_BYTES;
        JobWorkItem afterWork = null;
        claimScan:
        while (true) {
            Iterator<JobWorkItem> candidates;
            if (selectedWorks == null) {
                candidates = readyWorks(request, now, afterWork).iterator();
            } else {
                candidates = selectedWorks.stream().map(id -> required(findWorkItem(id))).iterator();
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
                    boolean countMatches = shard.count() == configuration.count();
                    boolean parameterMatches = Objects.equals(shard.parameter(), configuration.parameters().get(shard.index()));
                    boolean inputMatches = work.parameters().equals(run.parameters());
                    requireState(countMatches && parameterMatches && inputMatches, "分片信息与运行快照不一致");
                }
                if ((shard != null) != shards) {
                    continue;
                }
                if (hasBlockingExecution(run, now)) {
                    continue;
                }
                int attemptNumber = attemptCount(work.workItemId(), false) + 1;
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
                if (shards) {
                    Shard fixed = required(shard);
                    JobContext context = new JobContext(run.jobKey(), run.runId(), work.workItemId(), fixed.index(), fixed.count(), fixed.parameter(),
                            attempt.attemptId(), attemptNumber, run.scheduledAt());
                    var proposed = new ShardExecutionAssignment(context, run.handlerKey(), work.parameters(), expiresAt, deadline, now,
                            request.handlerCapabilities().get(run.handlerKey()));
                    int inputBytes = ExecutionInputLimits.assignmentTextBytes(proposed);
                    if (inputBytes > ExecutionInputLimits.MAX_ASSIGNMENT_TEXT_BYTES) {
                        ExecutionAttempt rejected = new ExecutionAttempt(attempt.attemptId(), work.workItemId(), attemptNumber, request.workerId(),
                                ExecutionAttemptState.REJECTED, now, expiresAt, deadline, now, "执行输入超过资源预算，未授予执行许可");
                        facts.insertAttempt(rejected);
                        JobWorkItemState state = JobWorkItemState.FAILED;
                        if (work.unresolvedExecution()) {
                            state = JobWorkItemState.UNKNOWN;
                        }
                        saveWork(work, state, null, work.unresolvedExecution(), work.availableAt());
                        continue;
                    }
                    if (inputBytes > remainingBytes) {
                        break claimScan;
                    }
                    remainingBytes -= inputBytes;
                }
                facts.insertAttempt(attempt);
                saveWork(work, JobWorkItemState.CLAIMED, attempt.attemptId(), work.unresolvedExecution(), work.availableAt());
                WorkContext context = new WorkContext(run.jobKey(), run.runId(), work.workItemId(), work.workKey(), attempt.attemptId(), attemptNumber, run.scheduledAt());
                assignments.add(new ExecutionAssignment(context, run.handlerKey(), work.parameters(), expiresAt, deadline));
            }
            if (selectedWorks != null || assignments.size() == request.capacity()) {
                break;
            }
        }
        ClaimReceipt receipt = new ClaimReceipt(request, assignments, shards);
        if (!assignments.isEmpty()) {
            facts.insertReceipt("claim", requestKey, "", 0, receipt);
        }
        return receipt.assignments();
    }

    @Override
    public LeaseRenewal startAttempt(String attemptId, String workerId, String startRequestId) {
        return atomic(() -> {
            lockAttempt(attemptId);
            identity(workerId, 512);
            identity(startRequestId);
            requireState(!startRequestId.isBlank(), "开始请求身份不能为空");
            Instant now = database.now();
            ExecutionAttempt attempt = required(findAttempt(attemptId));
            JobWorkItem work = required(findWorkItem(attempt.workItemId()));
            requireValidCurrent(workerId, attempt, work, now);
            JobRun run = required(findRun(work.runId()));
            requireState(!stopped(run, now), "运行已停止，不能发放开始许可");
            requireState(!hasBlockingExecution(run, now), "同任务还有未收尾运行、授权或旧协议风险");
            if (attempt.state() == ExecutionAttemptState.ACTIVE) {
                requireState(attempt.startRequestId() != null, "旧协议授权不能使用开始许可");
                requireSameRequest(attempt.startRequestId(), startRequestId);
            } else {
                requireState(attempt.state() == ExecutionAttemptState.GRANTED, "授权无法开始");
                ExecutionAttempt started = new ExecutionAttempt(attempt.attemptId(), attempt.workItemId(), attempt.attemptNumber(), attempt.workerId(),
                        ExecutionAttemptState.ACTIVE, attempt.claimedAt(), attempt.leaseExpiresAt(), attempt.deadlineAt(), null, null, startRequestId);
                facts.saveAttempt(started);
            }
            return new LeaseRenewal(attempt.leaseExpiresAt(), false, now);
        });
    }

    @Override
    public void releaseNotStarted(String attemptId, String workerId, String releaseRequestId, String reason) {
        atomic(() -> {
            lockAttempt(attemptId);
            identity(workerId, 512);
            identity(attemptId);
            identity(releaseRequestId);
            requireState(!releaseRequestId.isBlank() && !reason.isBlank(), "释放请求身份和原因不能为空");
            ReleaseReceipt requested = new ReleaseReceipt(workerId, releaseRequestId, reason);
            ReleaseReceipt previous = facts.receipt("release", attemptId, ReleaseReceipt.class);
            if (previous != null) {
                requireSameRequest(previous, requested);
                return true;
            }
            Instant now = database.now();
            ExecutionAttempt attempt = required(findAttempt(attemptId));
            JobWorkItem work = required(findWorkItem(attempt.workItemId()));
            requireValidCurrent(workerId, attempt, work, now);
            requireState(attempt.state() == ExecutionAttemptState.GRANTED, "授权已经开始或不支持未开始释放");
            JobRun run = required(findRun(work.runId()));
            JobWorkItemState nextState = ExecutionTransitions.afterNotStarted(run, work, now);
            endAttempt(attempt, ExecutionAttemptState.REJECTED, reason, now);
            saveWork(work, nextState, null, work.unresolvedExecution(), nextState == JobWorkItemState.READY ? now : work.availableAt());
            facts.insertReceipt("release", attemptId, "", 0, requested);
            return true;
        });
    }

    @Override
    public LeaseRenewal renew(String attemptId, String workerId, Duration leaseDuration) {
        return atomic(() -> {
            lockAttempt(attemptId);
            identity(workerId, 512);
            requirePositive(leaseDuration);
            Instant now = database.now();
            ExecutionAttempt attempt = required(findAttempt(attemptId));
            JobWorkItem work = required(findWorkItem(attempt.workItemId()));
            requireValidCurrent(workerId, attempt, work, now);
            Instant expiresAt = earlier(now.plus(leaseDuration), attempt.deadlineAt());
            if (expiresAt.isBefore(attempt.leaseExpiresAt())) {
                expiresAt = attempt.leaseExpiresAt();
            }
            ExecutionAttempt renewed = new ExecutionAttempt(attempt.attemptId(), attempt.workItemId(), attempt.attemptNumber(), attempt.workerId(),
                    attempt.state(), attempt.claimedAt(), expiresAt, attempt.deadlineAt(), null, null, attempt.startRequestId());
            facts.saveAttempt(renewed);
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
        lockAttempt(request.attemptId());
        identity(request.workerId(), 512);
        identity(request.attemptId());
        ReportExecutionRequest previous = facts.receipt("report", request.attemptId(), ReportExecutionRequest.class);
        if (previous != null) {
            requireSameRequest(previous, request);
            return true;
        }
        ExecutionAttempt attempt = required(findAttempt(request.attemptId()));
        JobWorkItem work = required(findWorkItem(attempt.workItemId()));
        JobRun run = required(findRun(work.runId()));
        Instant recordedAt = database.now();
        requireValidCurrent(request.workerId(), attempt, work, recordedAt);
        requireState(attempt.state() == ExecutionAttemptState.ACTIVE, "尚未获得开始许可");
        if ((expectedRunVersion != null && run.version() != expectedRunVersion) || (expectedWorkVersion != null && work.version() != expectedWorkVersion)) {
            return false;
        }
        boolean unresolved = work.unresolvedExecution() || request.outcome() == ExecutionOutcome.UNCONFIRMED;
        JobWorkItemState nextState = ExecutionTransitions.afterReport(run, work, request, budgetAttempts(work.workItemId()), recordedAt);
        requireState(expectedState == null || expectedState == nextState, "后继状态与执行事实和策略不符");
        ExecutionAttemptState outcome = switch (request.outcome()) {
            case SUCCEEDED -> ExecutionAttemptState.SUCCEEDED;
            case FAILED -> ExecutionAttemptState.FAILED;
            case STOPPED -> nextState == JobWorkItemState.READY ? ExecutionAttemptState.YIELDED : ExecutionAttemptState.CANCELLED;
            case UNCONFIRMED -> ExecutionAttemptState.UNCONFIRMED;
        };
        endAttempt(attempt, outcome, request.detail(), recordedAt);
        Instant availableAt = recordedAt;
        if (outcome != ExecutionAttemptState.YIELDED) {
            availableAt = nextAvailability(run, work, nextState, recordedAt);
        }
        saveWork(work, nextState, null, unresolved, availableAt);
        facts.insertReceipt("report", attempt.attemptId(), "", 0, request);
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
        lockAttempt(attemptId);
        identity(workerId, 512);
        ExecutionAttempt attempt = required(findAttempt(attemptId));
        JobWorkItem work = required(findWorkItem(attempt.workItemId()));
        JobRun run = required(findRun(work.runId()));
        if ((expectedRunVersion != null && run.version() != expectedRunVersion) || (expectedWorkVersion != null && work.version() != expectedWorkVersion)) {
            return false;
        }
        Instant recordedAt = database.now();
        if (!current(workerId, attempt, work) || (attempt.leaseExpiresAt().isAfter(recordedAt) && attempt.deadlineAt().isAfter(recordedAt))) {
            return false;
        }
        if (attempt.state() == ExecutionAttemptState.GRANTED) {
            JobWorkItemState nextState = ExecutionTransitions.afterNotStarted(run, work, recordedAt);
            requireState(expectedState == null || nextState == expectedState, "过期后继与当前事实不符");
            endAttempt(attempt, ExecutionAttemptState.REJECTED, "授权在开始许可前到期", recordedAt);
            saveWork(work, nextState, null, work.unresolvedExecution(), nextState == JobWorkItemState.READY ? recordedAt : work.availableAt());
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
            lockRun(runId);
            JobRun run = required(findRun(runId));
            return requestCancellationInTransaction(run, database.now());
        });
    }

    @Override
    public JobRun requestCancellation(CancelJobRunRequest request) {
        return atomic(() -> {
            lockRun(request.runId());
            identity(request.runId());
            identity(request.requestId());
            identity(request.operatorId());
            String receiptKey = key(request.runId(), request.requestId());
            JobRunCancellation previous = facts.receipt("run_cancellation", receiptKey, JobRunCancellation.class);
            if (previous != null) {
                requireSameRequest(previous.request(), request);
                return previous.after();
            }
            JobRun before = required(findRun(request.runId()));
            requireState(before.version() == request.expectedVersion(), "运行版本已变化");
            Instant now = database.now();
            JobRun after = requestCancellationInTransaction(before, now);
            long sequence = nextControlSequence("run_cancellation", request.runId());
            facts.insertReceipt("run_cancellation", receiptKey, request.runId(), sequence,
                    new JobRunCancellation(sequence, request, before, after, now));
            return after;
        });
    }

    @Override
    public List<JobRunCancellation> queryRunCancellations(String runId, long afterSequence, int limit) {
        return atomic(() -> history("run_cancellation", checked(runId), afterSequence, limit, JobRunCancellation.class));
    }

    private JobRun requestCancellationInTransaction(JobRun before, Instant now) {
        if (before.state() != JobRunState.OPEN || before.cancelRequestedAt() != null) {
            return before;
        }
        return saveRun(before, before.state(), now);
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
        lockWork(workItemId);
        JobWorkItem work = required(findWorkItem(workItemId));
        JobRun run = required(findRun(work.runId()));
        if ((expectedRunVersion != null && run.version() != expectedRunVersion) || (expectedWorkVersion != null && work.version() != expectedWorkVersion) || work.state() != JobWorkItemState.READY) {
            return false;
        }
        Instant recordedAt = database.now();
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
            lockWork(request.workItemId());
            identity(request.workItemId());
            identity(request.requestId());
            identity(request.operatorId());
            String requestKey = key(request.workItemId(), request.requestId());
            WorkItemResolution previous = facts.receipt("resolution", requestKey, WorkItemResolution.class);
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
                requireState(work.state() != JobWorkItemState.CLAIMED && attempts(work.workItemId()).stream().noneMatch(JdbcSchedulerStoreSupport::hasAuthorization), "仍存在活动执行授权");
                JobWorkItem result = saveWork(work, work.state(), null, false, work.availableAt());
                facts.insertReceipt("resolution", requestKey, work.workItemId(), result.version(), new WorkItemResolution(request, result, database.now()));
                return result;
            }
            JobWorkItemState next;
            boolean unresolved = work.unresolvedExecution();
            Instant availableAt = work.availableAt();
            switch (request.action()) {
                case CONFIRM_SUCCEEDED, CONFIRM_FAILED -> next = ExecutionTransitions.afterBusinessConfirmation(
                        run, work, request, recentResolutions(work));
                case RETRY -> {
                    requireState(work.state() == JobWorkItemState.BLOCKED, "仅处置待核实工作");
                    requireRetryBudget(run, work);
                    next = JobWorkItemState.READY;
                    availableAt = database.now().plus(run.executionPolicy().retryDelay());
                }
                case ABANDON -> {
                    requireState(work.state() == JobWorkItemState.BLOCKED, "仅处置待核实工作");
                    next = JobWorkItemState.ABANDONED;
                }
                case CONFIRM_EXECUTION_SAFE -> throw new IllegalStateException("执行风险核实已单独处理");
                default -> throw new IllegalArgumentException("不支持的处置动作");
            }
            JobWorkItem result = saveWork(work, next, null, unresolved, availableAt);
            facts.insertReceipt("resolution", requestKey, work.workItemId(), result.version(), new WorkItemResolution(request, result, database.now()));
            return result;
        });
    }

    private List<WorkItemResolution> recentResolutions(JobWorkItem work) {
        if (work.state() != JobWorkItemState.UNKNOWN) {
            return List.of();
        }
        return List.copyOf(facts.jdbc.query("SELECT receipt FROM t_tianshu_request WHERE operation='resolution' AND target_key=? ORDER BY result_version DESC LIMIT 2",
                (rs, row) -> facts.read(rs.getString(1), WorkItemResolution.class), identity(work.workItemId(), 1024)));
    }

    @Override
    public List<WorkItemResolution> queryWorkItemResolutions(String workItemId, long afterVersion, int limit) {
        return atomic(() -> history("resolution", checked(workItemId), afterVersion, limit, WorkItemResolution.class));
    }

    @Override
    public boolean closeRun(String runId, long expectedVersion) {
        return atomic(() -> {
            lockRun(runId);
            JobRun run = required(findRun(runId));
            if (run.state() != JobRunState.OPEN) {
                return true;
            }
            if (run.version() != expectedVersion) {
                return false;
            }
            // 中间回报只需找到一个未结束的工作，无需还原整轮分片快照。
            boolean pending = facts.jdbc.queryForObject("SELECT EXISTS(SELECT 1 FROM t_tianshu_work WHERE run_id=? "
                    + "AND state IN ('READY','CLAIMED','BLOCKED'))", Boolean.class, identity(runId));
            if (pending) {
                return false;
            }
            // 授权可能尚未回收，不能仅依据工作指针或租约时刻判断。
            boolean authorized = facts.jdbc.queryForObject("SELECT EXISTS(SELECT 1 FROM t_tianshu_work w "
                    + "JOIN t_tianshu_attempt a ON a.work_id=w.work_id WHERE w.run_id=? AND a.state IN ('ACTIVE','GRANTED'))",
                    Boolean.class, identity(runId));
            if (authorized) {
                return false;
            }
            List<JobWorkItemState> states = works(runId).stream().map(JobWorkItem::state).toList();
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
        return atomic(() -> facts.job(key));
    }

    @Override
    public @Nullable JobRun findRun(String runId) {
        return atomic(() -> facts.run(runId));
    }

    @Override
    public @Nullable JobWorkItem findWorkItem(String workItemId) {
        return atomic(() -> facts.work(workItemId));
    }

    @Override
    public @Nullable ExecutionAttempt findAttempt(String attemptId) {
        return atomic(() -> facts.attempt(attemptId));
    }

    @Override
    public List<JobRun> queryOpenRuns(@Nullable String afterRunId, int limit) {
        return atomic(() -> {
            requireState(limit > 0, "分页参数不合法");
            return List.copyOf(facts.jdbc.query("SELECT " + JdbcFacts.RUN_COLUMNS + " FROM t_tianshu_run WHERE state='OPEN' AND run_id>? ORDER BY run_id LIMIT ?",
                    facts.runRow, cursor(afterRunId), limit));
        });
    }

    @Override
    public List<JobRun> queryRuns(JobKey key, @Nullable String afterRunId, int limit) {
        return atomic(() -> {
            requireState(limit > 0, "分页参数不合法");
            return List.copyOf(facts.jdbc.query("SELECT " + JdbcFacts.RUN_COLUMNS + " FROM t_tianshu_run WHERE application=? AND job_name=? AND run_id>? ORDER BY run_id LIMIT ?",
                    facts.runRow, identity(key.application()), identity(key.name()), cursor(afterRunId), limit));
        });
    }

    @Override
    public List<JobRun> queryRecentRuns(JobRunQuery query) {
        return atomic(() -> {
            StringBuilder sql = new StringBuilder("SELECT " + JdbcFacts.RUN_COLUMNS
                    + " FROM t_tianshu_run WHERE application=? AND job_name=?");
            List<Object> parameters = new ArrayList<>();
            parameters.add(identity(query.jobKey().application()));
            parameters.add(identity(query.jobKey().name()));
            if (query.state() != null) {
                sql.append(" AND state=?");
                parameters.add(query.state().name());
            }
            if (query.acceptedFrom() != null) {
                sql.append(" AND (accepted_second>? OR (accepted_second=? AND accepted_nano>=?))");
                parameters.add(query.acceptedFrom().getEpochSecond());
                parameters.add(query.acceptedFrom().getEpochSecond());
                parameters.add(query.acceptedFrom().getNano());
            }
            if (query.acceptedUntil() != null) {
                sql.append(" AND (accepted_second<? OR (accepted_second=? AND accepted_nano<?))");
                parameters.add(query.acceptedUntil().getEpochSecond());
                parameters.add(query.acceptedUntil().getEpochSecond());
                parameters.add(query.acceptedUntil().getNano());
            }
            if (query.beforeAcceptedAt() != null) {
                sql.append(" AND (accepted_second<? OR (accepted_second=? AND (accepted_nano<? OR (accepted_nano=? AND run_id<?))))");
                parameters.add(query.beforeAcceptedAt().getEpochSecond());
                parameters.add(query.beforeAcceptedAt().getEpochSecond());
                parameters.add(query.beforeAcceptedAt().getNano());
                parameters.add(query.beforeAcceptedAt().getNano());
                parameters.add(identity(query.beforeRunId()));
            }
            sql.append(" ORDER BY accepted_second DESC,accepted_nano DESC,run_id DESC LIMIT ?");
            parameters.add(query.limit());
            return List.copyOf(facts.jdbc.query(sql.toString(), facts.runRow, parameters.toArray()));
        });
    }

    @Override
    public List<JobWorkItem> queryWorkItems(String runId, @Nullable String afterWorkItemId, int limit) {
        return atomic(() -> {
            requireState(limit > 0, "分页参数不合法");
            return List.copyOf(facts.jdbc.query("SELECT " + JdbcFacts.WORK_COLUMNS + " FROM t_tianshu_work WHERE run_id=? AND work_id>? ORDER BY work_id LIMIT ?",
                    facts.workRow, identity(runId), cursor(afterWorkItemId), limit));
        });
    }

    @Override
    public List<ExecutionAttempt> queryAttempts(String workItemId, int afterAttemptNumber, int limit) {
        return atomic(() -> {
            requireState(limit > 0 && afterAttemptNumber >= 0, "分页参数不合法");
            return List.copyOf(facts.jdbc.query("SELECT " + JdbcFacts.ATTEMPT_COLUMNS + " FROM t_tianshu_attempt WHERE work_id=? AND attempt_number>? ORDER BY attempt_number LIMIT ?",
                    facts.attemptRow, identity(workItemId), afterAttemptNumber, limit));
        });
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
        if (previous == null && facts.receipt("claim", requestKey, ClaimReceipt.class) != null) {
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
            List<JobWorkItem> page = readyWorks(request, candidateTime, after);
            if (page.isEmpty()) {
                break;
            }
            Map<String, JobRun> runs = facts.candidateRuns(page);
            for (JobWorkItem work : page) {
                after = work;
                if (selected.size() == CLAIM_PAGE_SIZE) {
                    return selected;
                }
                JobRun run = required(runs.get(work.runId()));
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
                if (stopped(run, candidateTime) || !supportsBinding(run, work, request)) {
                    continue;
                }
                if (hasBlockingExecution(run, candidateTime)) {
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

    private void lockRun(String runId) {
        if (database.shared()) {
            JobRun owner = required(facts.run(runId));
            database.lockJob(owner.jobKey());
        }
    }

    private void lockWork(String workItemId) {
        if (database.shared()) {
            JobWorkItem owner = required(facts.work(workItemId));
            lockRun(owner.runId());
        }
    }

    private void lockAttempt(String attemptId) {
        if (database.shared()) {
            ExecutionAttempt owner = required(facts.attempt(attemptId));
            lockWork(owner.workItemId());
        }
    }

    private <T> T atomic(Supplier<T> action) {
        return database.atomic(action);
    }

    private <T> List<T> history(String operation, String target, long afterVersion, int limit, Class<T> type) {
        requireState(afterVersion >= 0 && limit > 0, "历史分页参数不合法");
        return List.copyOf(facts.jdbc.query("SELECT receipt FROM t_tianshu_request WHERE operation=? AND target_key=? AND result_version>? ORDER BY result_version LIMIT ?",
                (rs, row)->facts.read(rs.getString(1), type), operation, identity(target, 1024), afterVersion, limit));
    }

    /**
     * 当前适配由单活动实例串行执行；最大值读取、事实变化和回执插入都在同一原子门内。
     */
    private long nextControlSequence(String operation, String target) {
        long previous = facts.jdbc.queryForObject(
                "SELECT COALESCE(MAX(result_version), 0) FROM t_tianshu_request WHERE operation=? AND target_key=?",
                Long.class, operation, identity(target, 1024));
        return Math.addExact(previous, 1L);
    }

    private static byte[] cursor(@Nullable String value) {
        return value == null ? new byte[0] : identity(value);
    }

    private static String checked(String value) {
        identity(value);
        return value;
    }

    /** 按可领取时间排队，未开始的工作重新入队后仍可立即接手。跨页时同一时刻的分片按工作标识续读。 */
    private List<JobWorkItem> readyWorks(ClaimWorkRequest request, Instant now, @Nullable JobWorkItem after) {
        Instant afterTime = after == null ? Instant.MIN : after.availableAt();
        byte[] afterId = after == null ? new byte[0] : identity(after.workItemId());
        return facts.jdbc.query("SELECT w.snapshot,w.state,w.version,w.current_attempt,w.unresolved,w.available_second,w.available_nano FROM t_tianshu_work w "
                + "JOIN t_tianshu_run r ON r.run_id=w.run_id WHERE r.application=? AND r.state='OPEN' AND w.state='READY' "
                + "AND (w.available_second<? OR (w.available_second=? AND w.available_nano<=?)) "
                + "AND (w.available_second,w.available_nano,w.work_id)>(?,?,?) "
                + "ORDER BY w.available_second,w.available_nano,w.work_id LIMIT ?",
                facts.workRow, identity(request.application()), now.getEpochSecond(), now.getEpochSecond(), now.getNano(),
                afterTime.getEpochSecond(), afterTime.getNano(), afterId, CLAIM_PAGE_SIZE);
    }

    private JobWorkItem saveWork(JobWorkItem work, JobWorkItemState state, @Nullable String currentAttemptId, boolean unresolved, Instant availableAt) {
        JobWorkItem result = new JobWorkItem(work.workItemId(), work.runId(), work.workKey(), work.parameters(), state,
                currentAttemptId, unresolved, availableAt, work.version() + 1, work.shard());
        facts.saveWork(result);
        return result;
    }

    private JobRun saveRun(JobRun run, JobRunState state, @Nullable Instant cancelRequestedAt) {
        JobRun result = new JobRun(run.runId(), run.jobKey(), run.definitionVersion(), run.handlerKey(), run.parameters(), run.executionPolicy(),
                run.triggerId(), run.scheduledAt(), run.acceptedAt(), state, cancelRequestedAt, run.version() + 1, run.sharding(), run.handlerCapability(),
                run.schedule(), run.trigger(), run.sourceRunId());
        facts.saveRun(result);
        return result;
    }

    private void endAttempt(ExecutionAttempt attempt, ExecutionAttemptState state, @Nullable String detail, Instant recordedAt) {
        facts.saveAttempt(new ExecutionAttempt(attempt.attemptId(), attempt.workItemId(), attempt.attemptNumber(), attempt.workerId(),
                state, attempt.claimedAt(), attempt.leaseExpiresAt(), attempt.deadlineAt(), recordedAt, detail, attempt.startRequestId()));
    }

    private List<JobWorkItem> works(String runId) {
        return facts.jdbc.query("SELECT " + JdbcFacts.WORK_COLUMNS + " FROM t_tianshu_work WHERE run_id=? ORDER BY work_id", facts.workRow, identity(runId));
    }

    private List<ExecutionAttempt> attempts(String workItemId) {
        return facts.jdbc.query("SELECT " + JdbcFacts.ATTEMPT_COLUMNS + " FROM t_tianshu_attempt WHERE work_id=? ORDER BY attempt_number", facts.attemptRow, identity(workItemId));
    }


    private int budgetAttempts(String workItemId) {
        return attemptCount(workItemId, true);
    }

    private int attemptCount(String workItemId, boolean budgetOnly) {
        String sql = "SELECT COUNT(*) FROM t_tianshu_attempt WHERE work_id=?";
        if (budgetOnly) {
            sql += " AND state NOT IN ('REJECTED','YIELDED')";
        }
        return facts.jdbc.queryForObject(sql, Integer.class, identity(workItemId));
    }

    private boolean exists(String sql, Object... parameters) {
        return facts.jdbc.queryForObject(sql, Long.class, parameters) != 0;
    }

    private void requireConfiguredCapability(ExecutionPolicy policy, @Nullable HandlerCapability capability) {
        if (capability == null) {
            requireState(policy.recoveryMode() == RecoveryMode.NONE, "未声明处理器能力不能启用自动恢复");
        } else {
            requireState(capability.supports(required(policy.recoveryMode())), "恢复策略超出处理器能力");
        }
    }

    private @Nullable HandlerCapability capabilityForNewRun(JobDefinition definition) {
        HandlerCapability declared = facts.handler(definition.key().application(), definition.handlerKey());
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
            return run.executionPolicy().recoveryMode() == RecoveryMode.NONE && !work.unresolvedExecution() && request.handlerCapabilities().isEmpty();
        }
        HandlerCapability local = request.handlerCapabilities().get(run.handlerKey());
        if (local == null || !expected.permits(local)) {
            return false;
        }
        if (!local.supports(required(run.executionPolicy().recoveryMode()))) {
            return false;
        }
        return expected.equals(facts.handler(run.jobKey().application(), run.handlerKey()));
    }

    /** 正式路径只阻挡未收尾轮次/授权，旧任意工作保留未核实风险门禁。 */
    private boolean hasUnfinishedRun(JobKey key, @Nullable String excluded) {
        return exists("SELECT COUNT(*) FROM t_tianshu_run r WHERE r.application=? AND r.job_name=? AND r.run_id<>? AND "
                + "(r.state='OPEN' OR EXISTS(SELECT 1 FROM t_tianshu_work w WHERE w.run_id=r.run_id AND "
                + "((r.sharded=FALSE AND w.unresolved=TRUE) OR EXISTS(SELECT 1 FROM t_tianshu_attempt a WHERE a.work_id=w.work_id AND a.state IN ('ACTIVE','GRANTED')))))",
                identity(key.application()), identity(key.name()), cursor(excluded));
    }

    private boolean hasBlockingExecution(JobRun run, Instant now) {
        if (run.sharding() != null) {
            return hasUnfinishedRun(run.jobKey(), run.runId());
        }
        return hasUnsafeExecution(run.jobKey(), run.runId(), now);
    }

    private boolean hasUnsafeExecution(JobKey key, @Nullable String excluded) {
        return hasUnsafeExecution(key, excluded, database.now());
    }

    private boolean hasUnsafeExecution(JobKey key, @Nullable String excluded, Instant now) {
        return exists("SELECT COUNT(*) FROM t_tianshu_run r JOIN t_tianshu_work w ON w.run_id=r.run_id WHERE r.application=? AND r.job_name=? AND r.run_id<>? "
                + "AND (w.unresolved=TRUE OR EXISTS(SELECT 1 FROM t_tianshu_attempt a WHERE a.work_id=w.work_id AND a.state IN ('ACTIVE','GRANTED') AND "
                + "(a.lease_second<? OR (a.lease_second=? AND a.lease_nano<=?) OR a.deadline_second<? OR (a.deadline_second=? AND a.deadline_nano<=?))))",
                identity(key.application()), identity(key.name()), cursor(excluded), now.getEpochSecond(), now.getEpochSecond(), now.getNano(), now.getEpochSecond(), now.getEpochSecond(), now.getNano());
    }

    private boolean stopped(JobRun run) {
        return stopped(run, database.now());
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
        return validTime(attempt, database.now());
    }

    private static boolean validTime(ExecutionAttempt attempt, Instant now) {
        return attempt.leaseExpiresAt().isAfter(now) && attempt.deadlineAt().isAfter(now);
    }

    private void requireValidCurrent(String workerId, ExecutionAttempt attempt, JobWorkItem work) {
        requireValidCurrent(workerId, attempt, work, database.now());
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
        requireState(!stopped(run, database.now()), "已停止运行不能重试");
        requireState(budgetAttempts(work.workItemId()) < run.executionPolicy().maxAttempts(), "尝试预算已经耗尽");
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

    private static String jobKey(JobKey jobKey) {
        identity(jobKey.application());
        identity(jobKey.name());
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

}
