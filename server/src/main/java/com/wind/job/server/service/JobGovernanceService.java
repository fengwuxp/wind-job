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
import com.wind.job.core.protocol.ProtocolPreconditions;
import com.wind.job.core.protocol.ShardAttemptId;
import com.wind.job.core.protocol.WindProtocolException;
import com.wind.job.server.clock.WindAuthoritativeClock;
import com.wind.job.server.domain.Job;
import com.wind.job.server.domain.JobApp;
import com.wind.job.server.domain.JobKey;
import com.wind.job.server.domain.JobRun;
import com.wind.job.server.domain.OperationAudit;
import com.wind.job.server.domain.ShardTask;
import com.wind.job.server.domain.TaskAttempt;
import com.wind.job.server.domain.WorkerNode;
import com.wind.job.server.store.JobRepository.JobStats;
import com.wind.job.server.store.Page;
import com.wind.job.server.store.RunRepository.RunHeader;
import com.wind.job.server.store.RunRepository.RunStats;
import com.wind.job.server.store.Store;
import com.wind.job.server.store.WorkerRepository.WorkerStats;
import com.wind.job.server.view.AppOverviewView;
import com.wind.job.server.view.AppSummaryView;
import com.wind.job.server.view.ShardView;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;

/**
 * 统一受理 Java 客户端和控制台的任务治理与运行查询用例。
 * 成功写命令与操作审计在同一事务内原子提交，定义、运行、节点与审计均按 {@code (namespace, appCode)} 严格隔离。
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

    public WindJobView saveJob(String app, WindJobDefinition definition, boolean overwrite,
                               @Nullable Long expectedVersion, String operator) {
        return saveJob(ProtocolPreconditions.DEFAULT_NAMESPACE, app, definition, overwrite, expectedVersion, operator);
    }

    /**
     * 保存任务定义，变更仅对后续创建的运行生效。
     *
     * @param namespace       所属命名空间
     * @param app             所属应用
     * @param definition      待保存的定义
     * @param overwrite       已存在时是否替换
     * @param expectedVersion 空表示不校验版本，0 仅允许创建，正数要求当前版本匹配
     * @param operator        操作者
     * @return 实际保存或保留的任务状态视图
     * @throws WindProtocolException 指定版本不匹配
     */
    public WindJobView saveJob(String namespace, String app, WindJobDefinition definition, boolean overwrite,
                               @Nullable Long expectedVersion, String operator) {
        ProtocolPreconditions.requireNamespace(namespace);
        return store.tx().execute(tx -> {
            store.apps().ensurePresent(namespace, app, clock.now());
            Job job = triggers.save(namespace, app, definition, overwrite, expectedVersion);
            audit(job.key(), null, "SAVE", operator, null);
            return job.view();
        });
    }

    public void setEnabled(String app, String jobCode, boolean enabled, String operator) {
        setEnabled(ProtocolPreconditions.DEFAULT_NAMESPACE, app, jobCode, enabled, operator);
    }

    /**
     * 启停自动计划调度，重复设置不重置游标；停用保留在途运行与显式手动触发能力。
     *
     * @param namespace 所属命名空间
     * @param app       所属应用
     * @param jobCode   任务编码
     * @param enabled   目标启用状态
     * @param operator  操作者
     * @throws WindProtocolException 任务不存在
     */
    public void setEnabled(String namespace, String app, String jobCode, boolean enabled, String operator) {
        JobKey key = new JobKey(namespace, app, jobCode);
        store.tx().executeWithoutResult(tx -> {
            Job job = runs.lockJob(key);
            if (job.definition().enabled() != enabled) {
                triggers.replace(job, job.definition().withEnabled(enabled));
            }
            audit(key, null, enabled ? "ENABLE" : "DISABLE", operator, null);
        });
    }

    public void deleteJob(String app, String jobCode, String operator) {
        deleteJob(ProtocolPreconditions.DEFAULT_NAMESPACE, app, jobCode, operator);
    }

    /**
     * 删除任务定义并保留历史运行与审计记录。
     *
     * @param namespace 所属命名空间
     * @param app       所属应用
     * @param jobCode   任务编码
     * @param operator  操作者
     * @throws WindProtocolException 任务不存在或仍有在途运行
     */
    public void deleteJob(String namespace, String app, String jobCode, String operator) {
        JobKey key = new JobKey(namespace, app, jobCode);
        store.tx().executeWithoutResult(tx -> {
            runs.lockJob(key);
            if (store.runs().hasRunning(key)) {
                throw WindProtocolException.conflict("任务仍有未结束的运行");
            }
            store.jobs().delete(key);
            audit(key, null, "DELETE", operator, null);
        });
    }

    public String triggerJob(String app, String jobCode, Map<String, Object> parameters,
                             @Nullable Duration delay, @Nullable String requestId, String operator) {
        return triggerJob(ProtocolPreconditions.DEFAULT_NAMESPACE, app, jobCode, parameters, delay, requestId, operator);
    }

    /**
     * 手动触发并立即冻结参数快照；延迟时长控制计划时刻与可领取时刻。
     *
     * @param namespace  所属命名空间
     * @param app        所属应用
     * @param jobCode    目标任务编码
     * @param parameters 本次运行动态覆盖参数
     * @param delay      从受理到允许领取的非负延迟时长，为空表示立即可领取
     * @param requestId  可选幂等请求号，为空时不跨调用去重
     * @param operator   操作者
     * @return 新建或同命名空间同应用同任务同请求号重放命中的运行标识
     * @throws WindProtocolException 任务不存在或广播无在线匹配目标
     */
    public String triggerJob(String namespace, String app, String jobCode, Map<String, Object> parameters,
                             @Nullable Duration delay, @Nullable String requestId, String operator) {
        if (delay != null && (delay.isNegative() || delay.compareTo(MAX_TRIGGER_DELAY) > 0)) {
            throw new IllegalArgumentException("delay 必须在 0 到 365 天之间");
        }
        JobKey key = new JobKey(namespace, app, jobCode);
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
            JobRun run = JobRun.start(namespace, app, merged, TriggerType.MANUAL, triggerKey, scheduled, now, null);
            runs.create(run, runs.planSlices(namespace, app, merged, now), scheduled);
            audit(key, run.runId(), "TRIGGER", operator, null);
            return run.runId();
        });
    }

    public void cancelRun(String app, String runId, @Nullable String reason, String operator) {
        cancelRun(ProtocolPreconditions.DEFAULT_NAMESPACE, app, runId, reason, operator);
    }

    /**
     * 请求取消运行：立即取消未领取分片，执行中分片通过心跳下发取消指令。
     *
     * @param namespace 所属命名空间
     * @param app       所属应用
     * @param runId     运行标识
     * @param reason    可空的取消原因
     * @param operator  操作者
     * @throws WindProtocolException 运行不存在或不属于该命名空间与应用
     */
    public void cancelRun(String namespace, String app, String runId, @Nullable String reason, String operator) {
        if (reason != null && reason.codePointCount(0, reason.length()) > OperationAudit.MAX_REASON_LENGTH) {
            throw new IllegalArgumentException("操作原因不能超过 " + OperationAudit.MAX_REASON_LENGTH + " 字符");
        }
        store.tx().executeWithoutResult(tx -> {
            RunHeader observed = runs.requireRunHeader(namespace, app, runId);
            if (observed.status() != JobRunStatus.RUNNING) {
                return;
            }
            Job job = store.jobs().find(observed.key(), true).orElse(null);
            if (job == null) {
                return;
            }
            JobRun run = runs.requireRun(namespace, app, runId, true);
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

    public String rerun(String app, String runId, RerunScope scope, @Nullable String requestId, String operator) {
        return rerun(ProtocolPreconditions.DEFAULT_NAMESPACE, app, runId, scope, requestId, operator);
    }

    /**
     * 按源运行的时间窗与定义快照创建新重跑运行。全量广播重新采样当前在线目标，其余保留原切片拓扑。
     *
     * @param namespace 所属命名空间
     * @param app       所属应用
     * @param runId     已终结的源运行标识
     * @param scope     重跑分片范围（{@link RerunScope#ALL} 或 {@link RerunScope#UNSUCCEEDED}）
     * @param requestId 任务内的重跑幂等请求号，为空时独立受理
     * @param operator  操作者
     * @return 新运行标识，或同一请求号重放时的既有运行标识
     * @throws WindProtocolException 源运行已清理或未结束、任务已删除、无符合条件分片或广播目标离线
     */
    public String rerun(String namespace, String app, String runId, RerunScope scope, @Nullable String requestId,
                        String operator) {
        String triggerKey = requestKey(TriggerType.RERUN, requestId);
        return store.tx().execute(tx -> {
            JobKey key = runs.requireRunHeader(namespace, app, runId).key();
            runs.lockJob(key);
            // 保持任务、运行的锁序，防止清理在读取快照和原分片之间删除源运行。
            JobRun source = runs.requireRun(namespace, app, runId, true);
            if (source.status() == JobRunStatus.RUNNING) {
                throw WindProtocolException.conflict("只能重跑已结束的运行");
            }
            JobRun existing = store.runs().findByTriggerKey(key, triggerKey).orElse(null);
            if (existing != null) {
                return existing.runId();
            }
            Instant now = clock.now();
            List<PlannedSlice> slices = rerunSlices(source, scope, now);
            JobRun run = JobRun.start(namespace, app, source.definition(), TriggerType.RERUN, triggerKey,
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
            List<PlannedSlice> current = runs.planSlices(source.namespace(), source.appCode(), definition, now);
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
            Set<String> active = Set.copyOf(runs.broadcastTargets(source.namespace(), source.appCode(),
                    definition.handlerName(), now));
            for (PlannedSlice slice : slices) {
                if (slice.targetWorkerId() == null || !active.contains(slice.targetWorkerId())) {
                    throw WindProtocolException.conflict("原广播目标已离线或不再支持该处理器，请改用全量广播重跑");
                }
            }
        }
        return slices;
    }

    /**
     * 汇总集群当前已出现记录的命名空间列表（始终包含 {@code default}）。
     *
     * @return 按字典序升序排列的命名空间列表
     */
    public List<String> namespaces() {
        return store.jobs().namespaces();
    }

    /**
     * 汇总默认命名空间下存在任务定义、在线节点或运行审计历史的应用编码列表。
     *
     * @return 按编码升序排列的去重应用列表
     */
    public List<String> apps() {
        return apps(ProtocolPreconditions.DEFAULT_NAMESPACE);
    }

    /**
     * 汇总指定命名空间下存在已登记元数据、任务定义或节点记录的应用编码列表。
     *
     * @param namespace 命名空间
     * @return 按编码升序排列的去重应用列表
     */
    public List<String> apps(String namespace) {
        ProtocolPreconditions.requireNamespace(namespace);
        return store.jobs().apps(namespace);
    }

    /**
     * 分页查询指定命名空间下的应用治理大盘，单次聚合应用元数据、任务数、运行态势与在线容量，支持按应用标识、名称、负责人与说明模糊过滤。
     *
     * @param namespace 命名空间
     * @param keyword   模糊搜索词，为空或空白时不过滤
     * @param page      从 1 开始的页号
     * @param size      每页条数（1..200）
     * @return 分页应用治理汇总视图
     */
    public Page<AppSummaryView> appSummaries(String namespace, @Nullable String keyword, int page, int size) {
        ProtocolPreconditions.requireNamespace(namespace);
        if (page < 1 || size < 1 || size > 200) {
            throw new IllegalArgumentException("分页参数超出有效范围");
        }
        if (keyword != null && keyword.codePointCount(0, keyword.length()) > 256) {
            throw new IllegalArgumentException("keyword 不能超过 256 字符");
        }
        Instant activeSince = clock.now().minus(settings.activeWorkerWindow());
        List<JobApp> registered = store.apps().listByNamespace(namespace);
        Map<String, JobApp> metadataByCode = new HashMap<>(registered.size());
        for (JobApp app : registered) {
            metadataByCode.put(app.appCode(), app);
        }
        Map<String, JobStats> jobStatsMap = store.jobs().statsByNamespace(namespace);
        Map<String, RunStats> runStatsMap = store.runs().statsByNamespace(namespace);
        Map<String, WorkerStats> workerStatsMap = store.workers().statsByNamespace(namespace, activeSince);

        TreeSet<String> allCodes = new TreeSet<>(metadataByCode.keySet());
        allCodes.addAll(jobStatsMap.keySet());
        allCodes.addAll(workerStatsMap.keySet());

        String normalizedKeyword = keyword == null ? "" : keyword.trim().toLowerCase(Locale.ROOT);
        List<AppSummaryView> matched = new ArrayList<>(allCodes.size());
        for (String code : allCodes) {
            JobApp meta = metadataByCode.get(code);
            JobStats jobStats = jobStatsMap.getOrDefault(code, JobStats.EMPTY);
            RunStats runStats = runStatsMap.getOrDefault(code, new RunStats(0L, 0L));
            WorkerStats workerStats = workerStatsMap.getOrDefault(code, WorkerStats.EMPTY);
            String appName = meta == null ? code : meta.appName();
            String owner = meta == null ? null : meta.owner();
            String description = meta == null ? null : meta.description();
            Instant updatedAt = meta == null ? null : meta.updatedAt();
            AppSummaryView view = new AppSummaryView(namespace, code, appName, owner, description,
                    jobStats.totalJobs(), jobStats.enabledJobs(), runStats.runningRuns(), runStats.failedRuns(),
                    workerStats.onlineWorkers(), workerStats.totalCapacity(), updatedAt);
            if (matchesAppKeyword(view, normalizedKeyword)) {
                matched.add(view);
            }
        }
        long total = matched.size();
        long offset = (long) (page - 1) * size;
        if (offset >= total) {
            return new Page<>(List.of(), total, page, size);
        }
        int fromIndex = (int) offset;
        int toIndex = (int) Math.min(total, offset + size);
        return new Page<>(List.copyOf(matched.subList(fromIndex, toIndex)), total, page, size);
    }

    /**
     * 查询单个应用的治理元数据与四象运行态势。
     *
     * @param namespace 命名空间
     * @param appCode   应用编码
     * @return 应用治理汇总视图
     * @throws WindProtocolException 应用未登记且无任务或节点记录
     */
    public AppSummaryView getApp(String namespace, String appCode) {
        ProtocolPreconditions.requireNamespace(namespace);
        JobKey.validate(appCode, "appCode");
        Optional<JobApp> meta = store.apps().find(namespace, appCode, false);
        JobStats jobStats = store.jobs().stats(namespace, appCode);
        if (meta.isEmpty() && jobStats.totalJobs() == 0 && !store.workers().hasAny(namespace, appCode)) {
            throw WindProtocolException.notFound("应用不存在");
        }
        return buildSingleAppSummary(namespace, appCode, meta.orElse(null), jobStats, clock.now());
    }

    /**
     * 登记新应用元数据；当应用已存在且未显式允许覆盖时拒绝重复创建，防止误覆盖既有归属信息。
     *
     * @param namespace   所属命名空间
     * @param appCode     应用编码
     * @param appName     可选应用展示名称
     * @param owner       可选负责人
     * @param description 可选职责说明
     * @param overwrite   应用已存在时是否允许覆盖元数据
     * @param operator    操作人
     * @return 保存后的应用汇总视图
     * @throws WindProtocolException 不允许覆盖时应用已存在
     */
    public AppSummaryView createApp(String namespace, String appCode, @Nullable String appName,
                                    @Nullable String owner, @Nullable String description,
                                    boolean overwrite, String operator) {
        ProtocolPreconditions.requireNamespace(namespace);
        JobKey.validate(appCode, "appCode");
        return store.tx().execute(tx -> {
            Instant now = clock.now();
            Optional<JobApp> existing = store.apps().find(namespace, appCode, true);
            JobStats jobStats = store.jobs().stats(namespace, appCode);
            boolean discoveredElsewhere = jobStats.totalJobs() > 0 || store.workers().hasAny(namespace, appCode);
            if (!overwrite && (existing.isPresent() || discoveredElsewhere)) {
                throw WindProtocolException.conflict("应用已存在: " + appCode);
            }
            JobApp saved = existing.isPresent()
                    ? existing.get().update(appName, owner, description, now)
                    : JobApp.create(namespace, appCode, appName, owner, description, now);
            store.apps().upsert(saved);
            auditApp(namespace, appCode, "SAVE_APP", operator, saved.appName(), now);
            return buildSingleAppSummary(namespace, appCode, saved, jobStats, now);
        });
    }

    /**
     * 更新已登记或已被任务/节点自动发现的应用元数据（应用名称、负责人、职责说明）。
     *
     * @param namespace   所属命名空间
     * @param appCode     应用编码
     * @param appName     新的展示名称，为空白时回退为应用编码
     * @param owner       新的负责人，为空白时清空
     * @param description 新的职责说明，为空白时清空
     * @param operator    操作人
     * @return 更新后的应用汇总视图
     * @throws WindProtocolException 应用不存在
     */
    public AppSummaryView updateApp(String namespace, String appCode, @Nullable String appName,
                                    @Nullable String owner, @Nullable String description, String operator) {
        ProtocolPreconditions.requireNamespace(namespace);
        JobKey.validate(appCode, "appCode");
        return store.tx().execute(tx -> {
            Instant now = clock.now();
            Optional<JobApp> existing = store.apps().find(namespace, appCode, true);
            JobStats jobStats = store.jobs().stats(namespace, appCode);
            if (existing.isEmpty() && jobStats.totalJobs() == 0 && !store.workers().hasAny(namespace, appCode)) {
                throw WindProtocolException.notFound("应用不存在");
            }
            JobApp updated = existing.isPresent()
                    ? existing.get().update(appName, owner, description, now)
                    : JobApp.create(namespace, appCode, appName, owner, description, now);
            store.apps().upsert(updated);
            auditApp(namespace, appCode, "SAVE_APP", operator, updated.appName(), now);
            return buildSingleAppSummary(namespace, appCode, updated, jobStats, now);
        });
    }

    public void deleteApp(String appCode, String operator) {
        deleteApp(ProtocolPreconditions.DEFAULT_NAMESPACE, appCode, operator);
    }

    /**
     * 安全退役删除空应用记录：要求该命名空间与应用下无任何任务定义、无在途运行且无在线节点，历史已完成运行与审计留存不受破坏。
     *
     * @param namespace 所属命名空间
     * @param appCode   应用编码
     * @param operator  操作人
     * @throws WindProtocolException 应用不存在或仍存在关联任务、在途运行或在线节点
     */
    public void deleteApp(String namespace, String appCode, String operator) {
        ProtocolPreconditions.requireNamespace(namespace);
        JobKey.validate(appCode, "appCode");
        store.tx().executeWithoutResult(tx -> {
            Instant now = clock.now();
            Optional<JobApp> existing = store.apps().find(namespace, appCode, true);
            if (store.jobs().stats(namespace, appCode).totalJobs() > 0) {
                throw WindProtocolException.conflict("应用下仍存在任务定义，请先删除任务");
            }
            if (store.runs().stats(namespace, appCode).runningRuns() > 0) {
                throw WindProtocolException.conflict("应用下仍有未结束的运行");
            }
            Instant activeSince = now.minus(settings.activeWorkerWindow());
            if (!store.workers().active(namespace, appCode, activeSince).isEmpty()) {
                throw WindProtocolException.conflict("应用下仍有在线 Worker 节点，请先停机下线");
            }
            boolean removedApp = store.apps().delete(namespace, appCode);
            int removedOfflineWorkers = store.workers().removeOfflineByApp(namespace, appCode, activeSince);
            if (!removedApp && removedOfflineWorkers == 0) {
                throw WindProtocolException.notFound("应用不存在");
            }
            String auditedName = existing.isPresent() ? existing.get().appName() : appCode;
            auditApp(namespace, appCode, "DELETE_APP", operator, auditedName, now);
        });
    }

    private AppSummaryView buildSingleAppSummary(String namespace, String appCode, @Nullable JobApp meta,
                                                 JobStats jobStats, Instant now) {
        RunStats runStats = store.runs().stats(namespace, appCode);
        List<WorkerNode> online = store.workers().active(namespace, appCode, now.minus(settings.activeWorkerWindow()));
        int totalCapacity = 0;
        for (WorkerNode worker : online) {
            totalCapacity += worker.capacity();
        }
        String appName = meta == null ? appCode : meta.appName();
        String owner = meta == null ? null : meta.owner();
        String description = meta == null ? null : meta.description();
        Instant updatedAt = meta == null ? null : meta.updatedAt();
        return new AppSummaryView(namespace, appCode, appName, owner, description,
                jobStats.totalJobs(), jobStats.enabledJobs(), runStats.runningRuns(), runStats.failedRuns(),
                online.size(), totalCapacity, updatedAt);
    }

    private static boolean matchesAppKeyword(AppSummaryView view, String lowerKeyword) {
        if (lowerKeyword.isEmpty()) {
            return true;
        }
        if (view.appCode().toLowerCase(Locale.ROOT).contains(lowerKeyword)
                || view.appName().toLowerCase(Locale.ROOT).contains(lowerKeyword)) {
            return true;
        }
        String owner = view.owner();
        if (owner != null && owner.toLowerCase(Locale.ROOT).contains(lowerKeyword)) {
            return true;
        }
        String description = view.description();
        return description != null && description.toLowerCase(Locale.ROOT).contains(lowerKeyword);
    }

    private void auditApp(String namespace, String appCode, String action, String operator,
                          @Nullable String reason, Instant now) {
        store.audits().append(new OperationAudit(namespace, appCode, "-", null, action, operator, reason, now));
    }

    /**
     * 查询指定命名空间与应用作用域的四象运行态势总览。
     *
     * @param namespace 命名空间
     * @param app       应用编码
     * @return 态势总览视图
     */
    public AppOverviewView overview(String namespace, String app) {
        ProtocolPreconditions.requireNamespace(namespace);
        JobKey.validate(app, "appCode");
        JobStats jobStats = store.jobs().stats(namespace, app);
        RunStats runStats = store.runs().stats(namespace, app);
        List<WorkerNode> online = store.workers().active(namespace, app, clock.now().minus(settings.activeWorkerWindow()));
        int totalCapacity = 0;
        for (WorkerNode worker : online) {
            totalCapacity += worker.capacity();
        }
        return new AppOverviewView(namespace, app, jobStats.totalJobs(), jobStats.enabledJobs(),
                runStats.runningRuns(), runStats.failedRuns(), online.size(), totalCapacity);
    }

    public Page<WindJobView> jobs(String app, int page, int size) {
        return jobs(ProtocolPreconditions.DEFAULT_NAMESPACE, app, null, null, null, page, size);
    }

    public Page<WindJobView> jobs(String namespace, String app, @Nullable String keyword,
                                  @Nullable Boolean enabled, @Nullable String triggerType, int page, int size) {
        ProtocolPreconditions.requireNamespace(namespace);
        JobKey.validate(app, "appCode");
        if (keyword != null && keyword.codePointCount(0, keyword.length()) > 256) {
            throw new IllegalArgumentException("keyword 不能超过 256 字符");
        }
        return store.jobs().list(namespace, app, keyword, enabled, triggerType, page, size);
    }

    public WindJobView getJob(String app, String jobCode) {
        return getJob(ProtocolPreconditions.DEFAULT_NAMESPACE, app, jobCode);
    }

    public WindJobView getJob(String namespace, String app, String jobCode) {
        return store.jobs().find(new JobKey(namespace, app, jobCode), false)
                .orElseThrow(() -> WindProtocolException.notFound("任务不存在")).view();
    }

    public Page<WindJobRunView> runs(String app, @Nullable String jobCode, int page, int size) {
        return runs(ProtocolPreconditions.DEFAULT_NAMESPACE, app, jobCode, null, null, page, size);
    }

    public Page<WindJobRunView> runs(String app, @Nullable String jobCode, @Nullable JobRunStatus status,
                                    int page, int size) {
        return runs(ProtocolPreconditions.DEFAULT_NAMESPACE, app, jobCode, null, status, page, size);
    }

    /**
     * 在指定命名空间与应用内查询运行。未指定的任务标识、关键字和状态不参与筛选，总数与当前页使用同一组条件。
     */
    public Page<WindJobRunView> runs(String namespace, String app, @Nullable String jobCode,
                                    @Nullable String keyword, @Nullable JobRunStatus status,
                                    int page, int size) {
        ProtocolPreconditions.requireNamespace(namespace);
        JobKey.validate(app, "appCode");
        if (jobCode != null && !jobCode.isBlank()) {
            JobKey.validate(jobCode, "jobCode");
        }
        if (keyword != null && keyword.codePointCount(0, keyword.length()) > 256) {
            throw new IllegalArgumentException("keyword 不能超过 256 字符");
        }
        return store.runs().list(namespace, app, jobCode, keyword, status, page, size);
    }

    public WindJobRunView getRun(String app, String runId) {
        return getRun(ProtocolPreconditions.DEFAULT_NAMESPACE, app, runId);
    }

    public WindJobRunView getRun(String namespace, String app, String runId) {
        return runs.requireRun(namespace, app, runId, false).view();
    }

    public Page<ShardView> shards(String app, String runId, int page, int size) {
        return shards(ProtocolPreconditions.DEFAULT_NAMESPACE, app, runId, page, size);
    }

    public Page<ShardView> shards(String namespace, String app, String runId, int page, int size) {
        runs.requireRunHeader(namespace, app, runId);
        Page<ShardTask> tasks = store.shards().list(runId, page, size);
        return new Page<>(tasks.items().stream().map(ShardView::from).toList(), tasks.total(), page, size);
    }

    public Page<TaskAttempt> attempts(String app, String runId, int index, int page, int size) {
        return attempts(ProtocolPreconditions.DEFAULT_NAMESPACE, app, runId, index, page, size);
    }

    public Page<TaskAttempt> attempts(String namespace, String app, String runId, int index, int page, int size) {
        runs.requireRunHeader(namespace, app, runId);
        return store.attempts().list(runId, index, page, size);
    }

    public List<String> logs(String app, String runId, int index, long epoch) {
        return logs(ProtocolPreconditions.DEFAULT_NAMESPACE, app, runId, index, epoch);
    }

    public List<String> logs(String namespace, String app, String runId, int index, long epoch) {
        runs.requireRunHeader(namespace, app, runId);
        return store.attempts().logs(new ShardAttemptId(runId, index, epoch))
                .orElseThrow(() -> WindProtocolException.notFound("尝试不存在")).lines();
    }

    public Page<WorkerNode> workers(String app, int page, int size) {
        return workers(ProtocolPreconditions.DEFAULT_NAMESPACE, app, page, size);
    }

    public Page<WorkerNode> workers(String namespace, String app, int page, int size) {
        ProtocolPreconditions.requireNamespace(namespace);
        JobKey.validate(app, "appCode");
        return store.workers().list(namespace, app, clock.now().minus(settings.activeWorkerWindow()), page, size);
    }

    public Page<OperationAudit> audits(String app, int page, int size) {
        return audits(ProtocolPreconditions.DEFAULT_NAMESPACE, app, page, size);
    }

    public Page<OperationAudit> audits(String namespace, String app, int page, int size) {
        ProtocolPreconditions.requireNamespace(namespace);
        JobKey.validate(app, "appCode");
        return store.audits().list(namespace, app, page, size);
    }

    private void audit(JobKey key, @Nullable String runId, String action, String operator, @Nullable String reason) {
        store.audits().append(new OperationAudit(key.namespace(), key.appCode(), key.jobCode(), runId,
                action, operator, reason, clock.now()));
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
        // 固定长度避免四列联合唯一键超出 utf8mb4 索引预算，完整输入参与去重。
        try {
            byte[] input = (type.name() + ":" + id).getBytes(StandardCharsets.UTF_8);
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(input));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("运行环境缺少 SHA-256", e);
        }
    }
}
