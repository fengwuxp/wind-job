package com.wind.job.server.service;

import com.wind.job.core.client.WindJobRunView;
import com.wind.job.core.client.WindJobView;
import com.wind.job.core.definition.WindJobDefinition;
import com.wind.job.core.definition.WindJobDispatch.PlannedSlice;
import com.wind.job.core.enums.DispatchMode;
import com.wind.job.core.enums.JobRunStatus;
import com.wind.job.core.enums.RerunScope;
import com.wind.job.core.enums.ShardStatus;
import com.wind.job.core.enums.TriggerType;
import com.wind.job.core.protocol.ShardAttemptId;
import com.wind.job.core.protocol.WindProtocolException;
import com.wind.job.server.clock.WindAuthoritativeClock;
import com.wind.job.server.domain.Job;
import com.wind.job.server.domain.JobKey;
import com.wind.job.server.domain.JobRun;
import com.wind.job.server.domain.OperationAudit;
import com.wind.job.server.domain.ShardTask;
import com.wind.job.server.domain.TaskAttempt;
import com.wind.job.server.domain.WorkerNode;
import com.wind.job.server.store.Page;
import com.wind.job.server.store.RunRepository.RunHeader;
import com.wind.job.server.store.Store;
import com.wind.job.server.view.ShardView;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * 统一受理 Java 客户端和控制台的作业治理与运行查询用例。
 * 成功写命令与操作审计在同一事务内原子提交，运行详情按应用范围严格隔离。
 */
@NullMarked
public final class JobGovernanceService {

    public static final Duration MAX_TRIGGER_DELAY = Duration.ofDays(365);

    private final Store store;
    private final WindAuthoritativeClock clock;
    private final JobTriggerCoordinator triggers;
    private final JobRunCoordinator runs;
    private final SchedulerSettings settings;

    JobGovernanceService(Store store, WindAuthoritativeClock clock, JobTriggerCoordinator triggers,
                         JobRunCoordinator runs, SchedulerSettings settings) {
        this.store = store;
        this.clock = clock;
        this.triggers = triggers;
        this.runs = runs;
        this.settings = settings;
    }

    /**
     * 保存作业定义，变更仅对后续创建的运行生效。
     *
     * @param app             所属应用
     * @param definition      待保存的定义
     * @param overwrite       已存在时是否替换
     * @param expectedVersion 空表示不校验版本，0 仅允许创建，正数要求当前版本匹配
     * @param operator        操作者
     * @return 实际保存或保留的作业状态视图
     * @throws WindProtocolException 指定版本不匹配
     */
    public WindJobView saveJob(String app, WindJobDefinition definition, boolean overwrite,
                               @Nullable Long expectedVersion, String operator) {
        return store.tx().execute(tx -> {
            Job job = triggers.save(app, definition, overwrite, expectedVersion);
            audit(job.key(), null, "SAVE", operator, null);
            return job.view();
        });
    }

    /**
     * 启停自动计划调度，重复设置不重置游标；停用保留在途运行与显式手动触发能力。
     *
     * @param app      所属应用
     * @param jobCode  作业编码
     * @param enabled  目标启用状态
     * @param operator 操作者
     * @throws WindProtocolException 作业不存在
     */
    public void setEnabled(String app, String jobCode, boolean enabled, String operator) {
        JobKey key = new JobKey(app, jobCode);
        store.tx().executeWithoutResult(tx -> {
            Job job = runs.lockJob(key);
            if (job.definition().enabled() != enabled) {
                triggers.replace(job, job.definition().withEnabled(enabled));
            }
            audit(key, null, enabled ? "ENABLE" : "DISABLE", operator, null);
        });
    }

    /**
     * 删除作业定义并保留历史运行与审计记录。
     *
     * @param app      所属应用
     * @param jobCode  作业编码
     * @param operator 操作者
     * @throws WindProtocolException 作业不存在或仍有在途运行
     */
    public void deleteJob(String app, String jobCode, String operator) {
        JobKey key = new JobKey(app, jobCode);
        store.tx().executeWithoutResult(tx -> {
            runs.lockJob(key);
            if (store.runs().hasRunning(key)) {
                throw WindProtocolException.conflict("作业仍有未结束的运行");
            }
            store.jobs().delete(key);
            audit(key, null, "DELETE", operator, null);
        });
    }

    /**
     * 手动触发并立即冻结参数快照；延迟时长控制计划时刻与可领取时刻。
     *
     * @param app        所属应用
     * @param jobCode    目标作业编码
     * @param parameters 本次运行动态覆盖参数
     * @param delay      从受理到允许领取的非负延迟时长，为空表示立即可领取
     * @param requestId  可选幂等请求号，为空时不跨调用去重
     * @param operator   操作者
     * @return 新建或同作业同请求号重放命中的运行标识
     * @throws WindProtocolException 作业不存在或广播无在线匹配目标
     */
    public String triggerJob(String app, String jobCode, Map<String, Object> parameters,
                             @Nullable Duration delay, @Nullable String requestId, String operator) {
        if (delay != null && (delay.isNegative() || delay.compareTo(MAX_TRIGGER_DELAY) > 0)) {
            throw new IllegalArgumentException("delay 必须在 0 到 365 天之间");
        }
        JobKey key = new JobKey(app, jobCode);
        String triggerKey = requestKey(TriggerType.MANUAL, requestId);
        return store.tx().execute(tx -> {
            Job job = runs.lockJob(key);
            JobRun existing = store.runs().findByTriggerKey(key, triggerKey).orElse(null);
            if (existing != null) {
                return existing.runId();
            }
            Instant now = clock.now();
            Instant scheduled = delay == null ? now : now.plus(delay);
            WindJobDefinition merged = merge(job.definition(), parameters);
            JobRun run = JobRun.start(app, merged, TriggerType.MANUAL, triggerKey, scheduled, now, null);
            runs.create(run, runs.planSlices(app, merged, now), scheduled);
            audit(key, run.runId(), "TRIGGER", operator, null);
            return run.runId();
        });
    }

    /**
     * 请求取消运行：立即取消未领取分片，执行中分片通过心跳下发取消指令。
     *
     * @param app      所属应用
     * @param runId    运行标识
     * @param reason   可空的取消原因
     * @param operator 操作者
     * @throws WindProtocolException 运行不存在或不属于该应用
     */
    public void cancelRun(String app, String runId, @Nullable String reason, String operator) {
        if (reason != null && reason.codePointCount(0, reason.length()) > OperationAudit.MAX_REASON_LENGTH) {
            throw new IllegalArgumentException("操作原因不能超过 " + OperationAudit.MAX_REASON_LENGTH + " 字符");
        }
        store.tx().executeWithoutResult(tx -> {
            RunHeader observed = runs.requireRunHeader(app, runId);
            if (observed.status() != JobRunStatus.RUNNING) {
                return;
            }
            Job job = store.jobs().find(observed.key(), true).orElse(null);
            if (job == null) {
                return;
            }
            JobRun run = runs.requireRun(app, runId, true);
            Instant now = clock.now();
            JobRun cancelled = run.cancel(now);
            if (cancelled == run) {
                return;
            }
            store.runs().update(cancelled);
            store.shards().cancelPending(runId);
            runs.aggregate(job, cancelled, now);
            audit(job.key(), runId, "CANCEL", operator, reason);
        });
    }

    /**
     * 按源运行的时间窗与定义快照创建新重跑运行。全量广播重新采样当前在线目标，其余保留原切片拓扑。
     *
     * @param app       所属应用
     * @param runId     已终结的源运行标识
     * @param scope     重跑分片范围（{@link RerunScope#ALL} 或 {@link RerunScope#UNSUCCEEDED}）
     * @param requestId 作业内的重跑幂等请求号，为空时独立受理
     * @param operator  操作者
     * @return 新运行标识，或同一请求号重放时的既有运行标识
     * @throws WindProtocolException 源运行已清理或未结束、作业已删除、无符合条件分片或广播目标离线
     */
    public String rerun(String app, String runId, RerunScope scope, @Nullable String requestId, String operator) {
        String triggerKey = requestKey(TriggerType.RERUN, requestId);
        return store.tx().execute(tx -> {
            JobKey key = runs.requireRunHeader(app, runId).key();
            runs.lockJob(key);
            // 保持作业、运行的锁序，防止清理在读取快照和原分片之间删除源运行。
            JobRun source = runs.requireRun(app, runId, true);
            if (source.status() == JobRunStatus.RUNNING) {
                throw WindProtocolException.conflict("只能重跑已结束的运行");
            }
            JobRun existing = store.runs().findByTriggerKey(key, triggerKey).orElse(null);
            if (existing != null) {
                return existing.runId();
            }
            Instant now = clock.now();
            List<PlannedSlice> slices = rerunSlices(source, scope, now);
            JobRun run = JobRun.start(app, source.definition(), TriggerType.RERUN, triggerKey,
                    source.scheduledAt(), now, runId);
            runs.create(run, slices, now);
            audit(key, run.runId(), "RERUN", operator, runId);
            return run.runId();
        });
    }

    private List<PlannedSlice> rerunSlices(JobRun source, RerunScope scope, Instant now) {
        WindJobDefinition definition = source.definition();
        boolean broadcast = definition.dispatch().mode() == DispatchMode.BROADCAST;
        boolean partial = scope == RerunScope.UNSUCCEEDED;
        if (broadcast && !partial) {
            List<PlannedSlice> current = runs.planSlices(source.appCode(), definition, now);
            if (current.isEmpty()) {
                throw WindProtocolException.conflict("没有在线且支持该处理器的广播目标");
            }
            return current;
        }
        List<PlannedSlice> slices = store.shards().byRun(source.runId()).stream()
                .filter(task -> !partial || task.status() != ShardStatus.SUCCEEDED)
                .map(task -> new PlannedSlice(task.shard(), task.targetWorkerId())).toList();
        if (slices.isEmpty()) {
            String message = broadcast ? "没有未成功分片，请改用全量广播重跑" : "没有未成功分片";
            throw WindProtocolException.conflict(message);
        }
        if (broadcast) {
            Set<String> active = Set.copyOf(runs.broadcastTargets(source.appCode(), definition.handlerName(), now));
            for (PlannedSlice slice : slices) {
                if (slice.targetWorkerId() == null || !active.contains(slice.targetWorkerId())) {
                    throw WindProtocolException.conflict("原广播目标已离线或不再支持该处理器，请改用全量广播重跑");
                }
            }
        }
        return slices;
    }

    /**
     * 汇总当前存在作业定义、在线节点或运行审计历史的应用编码列表。
     *
     * @return 按编码升序排列的去重应用列表
     */
    public List<String> apps() {
        return store.jobs().apps();
    }

    public Page<WindJobView> jobs(String app, int page, int size) {
        JobKey.validate(app, "appCode");
        return store.jobs().list(app, page, size);
    }

    public WindJobView getJob(String app, String jobCode) {
        return store.jobs().find(new JobKey(app, jobCode), false)
                .orElseThrow(() -> WindProtocolException.notFound("作业不存在")).view();
    }

    public Page<WindJobRunView> runs(String app, @Nullable String jobCode, int page, int size) {
        return runs(app, jobCode, null, page, size);
    }

    /**
     * 在指定应用内查询运行。未指定的作业和状态不参与筛选，总数与当前页使用同一组条件。
     */
    public Page<WindJobRunView> runs(String app, @Nullable String jobCode, @Nullable JobRunStatus status,
                                    int page, int size) {
        JobKey.validate(app, "appCode");
        if (jobCode != null) {
            JobKey.validate(jobCode, "jobCode");
        }
        return store.runs().list(app, jobCode, status, page, size);
    }

    public WindJobRunView getRun(String app, String runId) {
        return runs.requireRun(app, runId, false).view();
    }

    public Page<ShardView> shards(String app, String runId, int page, int size) {
        runs.requireRunHeader(app, runId);
        Page<ShardTask> tasks = store.shards().list(runId, page, size);
        return new Page<>(tasks.items().stream().map(ShardView::from).toList(), tasks.total(), page, size);
    }

    public Page<TaskAttempt> attempts(String app, String runId, int index, int page, int size) {
        runs.requireRunHeader(app, runId);
        return store.attempts().list(runId, index, page, size);
    }

    public List<String> logs(String app, String runId, int index, long epoch) {
        runs.requireRunHeader(app, runId);
        return store.attempts().logs(new ShardAttemptId(runId, index, epoch))
                .orElseThrow(() -> WindProtocolException.notFound("尝试不存在")).lines();
    }

    public Page<WorkerNode> workers(String app, int page, int size) {
        JobKey.validate(app, "appCode");
        return store.workers().list(app, clock.now().minus(settings.activeWorkerWindow()), page, size);
    }

    public Page<OperationAudit> audits(String app, int page, int size) {
        JobKey.validate(app, "appCode");
        return store.audits().list(app, page, size);
    }

    private void audit(JobKey key, @Nullable String runId, String action, String operator, @Nullable String reason) {
        store.audits().append(new OperationAudit(key.appCode(), key.jobCode(), runId, action, operator, reason, clock.now()));
    }

    private static WindJobDefinition merge(WindJobDefinition original, Map<String, Object> parameters) {
        if (parameters.isEmpty()) {
            return original;
        }
        Map<String, Object> merged = new HashMap<>(original.parameters());
        merged.putAll(parameters);
        return new WindJobDefinition(original.jobCode(), original.name(), original.description(), original.handlerName(),
                original.trigger(), original.dispatch(), original.retryPolicy(), original.executionTimeout(),
                merged, original.enabled());
    }

    private static String requestKey(TriggerType type, @Nullable String requestId) {
        String id = requestId == null ? UUID.randomUUID().toString() : requestId;
        JobKey.validate(id, "requestId");
        // 固定长度避免三列联合唯一键超出 utf8mb4 索引预算，完整输入参与去重。
        try {
            byte[] input = (type.name() + ":" + id).getBytes(StandardCharsets.UTF_8);
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(input));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("运行环境缺少 SHA-256", e);
        }
    }
}
