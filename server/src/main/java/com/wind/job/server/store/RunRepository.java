package com.wind.job.server.store;

import com.wind.job.core.client.WindJobRunView;
import com.wind.job.core.definition.WindJobDefinition;
import com.wind.job.core.enums.JobRunStatus;
import com.wind.job.core.enums.TriggerType;
import com.wind.job.core.protocol.ProtocolPreconditions;
import com.wind.job.server.domain.JobKey;
import com.wind.job.server.domain.JobRun;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.RowMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * 持久化运行快照。创建后只有状态、取消和结束时刻能变更。
 */
@NullMarked
public final class RunRepository {

    private static final String COLUMNS = "run_id, namespace, app_code, job_code, job_name, snapshot_json,"
            + " trigger_type, trigger_key, scheduled_at, created_at, status, cancel_requested_at,"
            + " completed_at, source_run_id";
    private static final String BY_JOB = " FROM wind_job_run WHERE namespace = ? AND app_code = ? AND job_code = ?";

    private final JdbcOperations jdbc;
    private final JsonMapper json;
    private final RowMapper<JobRun> mapper;

    RunRepository(JdbcOperations jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
        mapper = (rs, row) -> new JobRun(rs.getString("namespace"), rs.getString("app_code"), rs.getString("run_id"),
                json.readValue(rs.getString("snapshot_json"), WindJobDefinition.class),
                TriggerType.valueOf(rs.getString("trigger_type")), rs.getString("trigger_key"),
                Millis.read(rs, "scheduled_at"), Millis.read(rs, "created_at"),
                JobRunStatus.valueOf(rs.getString("status")), Millis.readNullable(rs, "cancel_requested_at"),
                Millis.readNullable(rs, "completed_at"), rs.getString("source_run_id"));
    }

    public void insert(JobRun run) {
        WindJobDefinition definition = run.definition();
        jdbc.update("INSERT INTO wind_job_run (" + COLUMNS + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                run.runId(), run.namespace(), run.appCode(), definition.jobCode(), definition.name(),
                json.writeValueAsString(definition), run.triggerType().name(), run.triggerKey(),
                run.scheduledAt().toEpochMilli(), run.createdAt().toEpochMilli(), run.status().name(),
                Millis.of(run.cancelRequestedAt()), Millis.of(run.completedAt()), run.sourceRunId());
    }

    /**
     * 读取运行及执行快照。锁定读取应在任务锁之后执行。
     *
     * @param runId 全局运行标识
     * @param lock  是否持有行锁直到事务结束
     * @return 不存在时为空
     */
    public Optional<JobRun> find(String runId, boolean lock) {
        String sql = "SELECT " + COLUMNS + " FROM wind_job_run WHERE run_id = ?";
        if (lock) {
            sql += " FOR UPDATE";
        }
        return jdbc.query(sql, mapper, runId).stream().findFirst();
    }

    /**
     * 仅读取运行的归属与状态头信息，避免在归属校验和按序取锁前反复加载并反序列化完整定义快照。
     *
     * @param runId 全局运行标识
     * @return 运行归属与当前状态，不存在时为空
     */
    public Optional<RunHeader> findHeader(String runId) {
        return jdbc.query("SELECT namespace, app_code, job_code, status FROM wind_job_run WHERE run_id = ?",
                (rs, row) -> new RunHeader(rs.getString("namespace"), rs.getString("app_code"),
                        rs.getString("job_code"), JobRunStatus.valueOf(rs.getString("status"))),
                runId).stream().findFirst();
    }

    public Optional<JobRun> findByTriggerKey(JobKey key, String triggerKey) {
        return jdbc.query("SELECT " + COLUMNS + BY_JOB + " AND trigger_key = ?", mapper,
                key.namespace(), key.appCode(), key.jobCode(), triggerKey).stream().findFirst();
    }

    /**
     * 写入首次取消意图或终态，始终保留运行的原始快照。
     *
     * @param run 已锁定并完成状态转换的运行
     * @throws IllegalStateException 运行已结束或不存在
     */
    public void update(JobRun run) {
        int rows = jdbc.update("UPDATE wind_job_run SET status = ?, cancel_requested_at = ?, completed_at = ?"
                        + " WHERE run_id = ? AND status = 'RUNNING'", run.status().name(),
                Millis.of(run.cancelRequestedAt()), Millis.of(run.completedAt()), run.runId());
        if (rows != 1) {
            throw new IllegalStateException("运行已结束，禁止覆盖结果");
        }
    }

    public boolean hasRunning(JobKey key) {
        return !jdbc.queryForList("SELECT run_id" + BY_JOB + " AND status = 'RUNNING' LIMIT 1", String.class,
                key.namespace(), key.appCode(), key.jobCode()).isEmpty();
    }

    public Page<WindJobRunView> list(String app, @Nullable String jobCode, int page, int size) {
        return list(ProtocolPreconditions.DEFAULT_NAMESPACE, app, jobCode, null, null, page, size);
    }

    public Page<WindJobRunView> list(String app, @Nullable String jobCode, @Nullable JobRunStatus status,
                                    int page, int size) {
        return list(ProtocolPreconditions.DEFAULT_NAMESPACE, app, jobCode, null, status, page, size);
    }

    /**
     * 在指定命名空间与应用内按创建时间、运行标识倒序分页。任务标识、模糊搜索词和状态筛选同时取交集生效。
     *
     * @param namespace 命名空间
     * @param app       应用编码
     * @param jobCode   任务精确标识，空表示不限
     * @param keyword   任务标识或任务名称模糊搜索词，空表示不限
     * @param status    运行状态，空表示所有状态
     * @param page      从 1 开始的页号
     * @param size      每页 1 到 200 条
     * @return 当前页及同一筛选条件下的总数
     * @throws IllegalArgumentException 页号或每页条数超出范围
     */
    public Page<WindJobRunView> list(String namespace, String app, @Nullable String jobCode,
                                    @Nullable String keyword, @Nullable JobRunStatus status,
                                    int page, int size) {
        StringBuilder from = new StringBuilder("FROM wind_job_run WHERE namespace = ? AND app_code = ?");
        List<Object> args = new ArrayList<>(6);
        args.add(namespace);
        args.add(app);
        if (jobCode != null && !jobCode.isBlank()) {
            from.append(" AND job_code = ?");
            args.add(jobCode);
        }
        if (keyword != null && !keyword.isBlank()) {
            String pattern = JobRepository.toContainsPattern(keyword);
            from.append(" AND (LOWER(job_code) LIKE ? ESCAPE '!' OR LOWER(job_name) LIKE ? ESCAPE '!')");
            args.add(pattern);
            args.add(pattern);
        }
        if (status != null) {
            from.append(" AND status = ?");
            args.add(status.name());
        }
        return Page.select(jdbc, COLUMNS, from.toString(), "created_at DESC, run_id DESC",
                (rs, row) -> mapper.mapRow(rs, row).view(), page, size, args.toArray());
    }

    /**
     * 统计指定命名空间与应用下的运行中与失败运行批次数量。
     *
     * @param namespace 命名空间
     * @param app       应用编码
     * @return 运行状态统计快照
     */
    public RunStats stats(String namespace, String app) {
        long[] counts = new long[2];
        jdbc.query("SELECT status, COUNT(*) AS cnt FROM wind_job_run"
                        + " WHERE namespace = ? AND app_code = ? AND status IN ('RUNNING', 'FAILED') GROUP BY status",
                rs -> {
                    String status = rs.getString("status");
                    long count = rs.getLong("cnt");
                    if ("RUNNING".equals(status)) {
                        counts[0] = count;
                    } else if ("FAILED".equals(status)) {
                        counts[1] = count;
                    }
                }, namespace, app);
        return new RunStats(counts[0], counts[1]);
    }

    /**
     * 按应用分组批量统计指定命名空间下的运行中与失败运行批次数量，避免应用总览出现 N+1 查询。
     *
     * @param namespace 命名空间
     * @return 应用编码到运行统计快照的映射
     */
    public Map<String, RunStats> statsByNamespace(String namespace) {
        Map<String, long[]> grouped = new HashMap<>();
        jdbc.query("SELECT app_code, status, COUNT(*) AS cnt FROM wind_job_run"
                        + " WHERE namespace = ? AND status IN ('RUNNING', 'FAILED') GROUP BY app_code, status",
                rs -> {
                    String appCode = rs.getString("app_code");
                    String status = rs.getString("status");
                    long count = rs.getLong("cnt");
                    long[] counts = grouped.computeIfAbsent(appCode, key -> new long[2]);
                    if ("RUNNING".equals(status)) {
                        counts[0] = count;
                    } else if ("FAILED".equals(status)) {
                        counts[1] = count;
                    }
                }, namespace);
        Map<String, RunStats> result = new HashMap<>(grouped.size());
        grouped.forEach((appCode, counts) -> result.put(appCode, new RunStats(counts[0], counts[1])));
        return result;
    }

    /**
     * 在清理事务内锁定一批过期终态运行，跳过其他事务已锁定的行。
     *
     * @param before 过期截止时刻（早于该时刻完成的终态运行可清理）
     * @param limit  每批最多锁定的运行数，跳过其他事务已锁行时可能扫描更多记录
     * @return 已锁定的终态运行标识，不承诺批内顺序
     */
    public List<String> lockExpiredCompletedIds(Instant before, int limit) {
        // H2 会在排序前锁住所有候选行，直接限制可锁定的行数才能保持小批次。
        return jdbc.queryForList("SELECT run_id FROM wind_job_run WHERE status <> 'RUNNING' AND completed_at < ?"
                + " LIMIT ? FOR UPDATE SKIP LOCKED", String.class, before.toEpochMilli(), limit);
    }

    /**
     * 按主键批量删除已进入终态的运行记录。
     *
     * @param runIds 本事务已锁定且已删除明细的终态运行标识集合
     * @return 实际删除的运行行数
     */
    public int deleteCompletedByIds(List<String> runIds) {
        if (runIds.isEmpty()) {
            return 0;
        }
        String slots = String.join(",", Collections.nCopies(runIds.size(), "?"));
        return jdbc.update("DELETE FROM wind_job_run WHERE status <> 'RUNNING' AND run_id IN (" + slots + ")",
                runIds.toArray());
    }

    /**
     * 一次查询节点所持运行的取消信息，不锁运行行以避免与结算的锁顺序冲突。
     *
     * @param runIds 持有租约的运行标识
     * @return 只包含已请求取消的运行及其首次请求时刻
     */
    public Map<String, Instant> cancellations(Collection<String> runIds) {
        if (runIds.isEmpty()) {
            return Map.of();
        }
        Map<String, Instant> result = new HashMap<>();
        String slots = String.join(",", Collections.nCopies(runIds.size(), "?"));
        jdbc.query("SELECT run_id, cancel_requested_at FROM wind_job_run WHERE cancel_requested_at IS NOT NULL"
                + " AND run_id IN (" + slots + ")", rs -> {
            result.put(rs.getString("run_id"), Millis.read(rs, "cancel_requested_at"));
        }, runIds.toArray());
        return result;
    }

    /**
     * 不含冻结定义快照的轻量运行归属与状态头信息。
     *
     * @param namespace 所属命名空间
     * @param appCode   所属应用编码
     * @param jobCode   所属任务编码
     * @param status    运行当前聚合状态
     */
    public record RunHeader(String namespace, String appCode, String jobCode, JobRunStatus status) {

        public JobKey key() {
            return new JobKey(namespace, appCode, jobCode);
        }
    }

    /**
     * 应用作用域内的运行状态统计快照。
     *
     * @param runningRuns 在途运行数量
     * @param failedRuns  失败运行数量
     */
    public record RunStats(long runningRuns, long failedRuns) {
    }
}
