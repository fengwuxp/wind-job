package com.wind.job.server.store;

import com.wind.job.core.client.WindJobView;
import com.wind.job.core.definition.WindJobDefinition;
import com.wind.job.core.protocol.ProtocolPreconditions;
import com.wind.job.server.domain.Job;
import com.wind.job.server.domain.JobKey;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.RowMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;

/**
 * 任务按命名空间与应用两级隔离，改配比较版本，调度同时比较原计划时间。行锁只在调用方事务内有效。
 */
@NullMarked
public final class JobRepository {

    private static final String COLUMNS = "namespace, app_code, job_code, job_name, enabled, trigger_type,"
            + " definition, version, next_trigger_at, buffered_trigger_at";
    private static final String BY_KEY = " WHERE namespace = ? AND app_code = ? AND job_code = ?";

    private final JdbcOperations jdbc;
    private final JsonMapper json;
    private final RowMapper<Job> mapper;

    JobRepository(JdbcOperations jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
        this.mapper = (rs, row) -> new Job(
                new JobKey(rs.getString("namespace"), rs.getString("app_code"), rs.getString("job_code")),
                json.readValue(rs.getString("definition"), WindJobDefinition.class),
                rs.getLong("version"),
                Millis.readNullable(rs, "next_trigger_at"),
                Millis.readNullable(rs, "buffered_trigger_at"));
    }

    public void insert(Job job) {
        WindJobDefinition definition = job.definition();
        jdbc.update("INSERT INTO wind_job (" + COLUMNS + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                job.key().namespace(), job.key().appCode(), job.key().jobCode(), definition.name(),
                definition.enabled(), definition.trigger().type(), json.writeValueAsString(definition),
                job.version(), Millis.of(job.nextTriggerAt()), Millis.of(job.bufferedTriggerAt()));
    }

    /**
     * 查找单个任务。涉及运行聚合的写操作须先锁定对应任务。
     *
     * @param key  命名空间与应用内的任务身份
     * @param lock 是否锁至事务结束
     * @return 当前定义与计划，不存在返回空
     */
    public Optional<Job> find(JobKey key, boolean lock) {
        String sql = "SELECT " + COLUMNS + " FROM wind_job" + BY_KEY;
        if (lock) {
            sql += " FOR UPDATE";
        }
        return jdbc.query(sql, mapper, key.namespace(), key.appCode(), key.jobCode()).stream().findFirst();
    }

    public Page<WindJobView> list(String app, int page, int size) {
        return list(ProtocolPreconditions.DEFAULT_NAMESPACE, app, null, null, null, page, size);
    }

    /**
     * 在指定命名空间与应用内分页检索任务，支持关键字（大小写不敏感模糊匹配任务标识与名称）、启用状态与触发类型组合过滤。
     *
     * @param namespace   命名空间
     * @param app         应用编码
     * @param keyword     模糊搜索词，为空或空白时不筛选
     * @param enabled     启用状态筛选，为空时不筛选
     * @param triggerType 触发器类型筛选，为空或空白时不筛选
     * @param page        页号（从 1 起）
     * @param size        每页条数（1..200）
     * @return 分页任务视图
     */
    public Page<WindJobView> list(String namespace, String app, @Nullable String keyword,
                                  @Nullable Boolean enabled, @Nullable String triggerType, int page, int size) {
        StringBuilder from = new StringBuilder("FROM wind_job WHERE namespace = ? AND app_code = ?");
        List<Object> args = new ArrayList<>(6);
        args.add(namespace);
        args.add(app);
        if (keyword != null && !keyword.isBlank()) {
            String pattern = toContainsPattern(keyword);
            from.append(" AND (LOWER(job_code) LIKE ? ESCAPE '!' OR LOWER(job_name) LIKE ? ESCAPE '!')");
            args.add(pattern);
            args.add(pattern);
        }
        if (enabled != null) {
            from.append(" AND enabled = ?");
            args.add(enabled);
        }
        if (triggerType != null && !triggerType.isBlank()) {
            from.append(" AND trigger_type = ?");
            args.add(triggerType.trim().toUpperCase(Locale.ROOT));
        }
        return Page.select(jdbc, COLUMNS, from.toString(), "job_code",
                (rs, row) -> mapper.mapRow(rs, row).view(), page, size, args.toArray());
    }

    /**
     * 统计指定命名空间与应用下的任务总数与已启用数量。
     *
     * @param namespace 命名空间
     * @param app       应用编码
     * @return 任务统计快照
     */
    public JobStats stats(String namespace, String app) {
        JobStats stats = jdbc.queryForObject(
                "SELECT COUNT(*) AS total_jobs, COALESCE(SUM(CASE WHEN enabled THEN 1 ELSE 0 END), 0) AS enabled_jobs"
                        + " FROM wind_job WHERE namespace = ? AND app_code = ?",
                (rs, row) -> new JobStats(rs.getLong("total_jobs"), rs.getLong("enabled_jobs")),
                namespace, app);
        return stats == null ? JobStats.EMPTY : stats;
    }

    /**
     * 按应用分组批量统计指定命名空间下的任务总数与已启用数量，避免应用总览出现 N+1 查询。
     *
     * @param namespace 命名空间
     * @return 应用编码到任务统计快照的映射
     */
    public Map<String, JobStats> statsByNamespace(String namespace) {
        Map<String, JobStats> result = new HashMap<>();
        jdbc.query(
                "SELECT app_code, COUNT(*) AS total_jobs,"
                        + " COALESCE(SUM(CASE WHEN enabled THEN 1 ELSE 0 END), 0) AS enabled_jobs"
                        + " FROM wind_job WHERE namespace = ? GROUP BY app_code",
                rs -> {
                    result.put(rs.getString("app_code"),
                            new JobStats(rs.getLong("total_jobs"), rs.getLong("enabled_jobs")));
                },
                namespace);
        return result;
    }

    /**
     * 汇总集群中所有已出现记录的命名空间列表（始终包含默认空间 {@code default}）。
     *
     * @return 按字典序升序排列的命名空间列表
     */
    public List<String> namespaces() {
        List<String> rows = jdbc.queryForList("SELECT DISTINCT namespace FROM wind_job_app"
                + " UNION SELECT DISTINCT namespace FROM wind_job"
                + " UNION SELECT DISTINCT namespace FROM wind_job_worker"
                + " UNION SELECT DISTINCT namespace FROM wind_job_run"
                + " UNION SELECT DISTINCT namespace FROM wind_job_audit",
                String.class);
        TreeSet<String> sorted = new TreeSet<>(rows);
        sorted.add(ProtocolPreconditions.DEFAULT_NAMESPACE);
        return List.copyOf(sorted);
    }

    public List<String> apps() {
        return apps(ProtocolPreconditions.DEFAULT_NAMESPACE);
    }

    /**
     * 汇总指定命名空间下已登记应用元数据、存在任务定义或存在注册节点的应用编码列表。
     *
     * @param namespace 命名空间
     * @return 按应用编码升序排列的去重列表
     */
    public List<String> apps(String namespace) {
        return jdbc.queryForList("SELECT DISTINCT app_code FROM wind_job_app WHERE namespace = ?"
                + " UNION SELECT DISTINCT app_code FROM wind_job WHERE namespace = ?"
                + " UNION SELECT DISTINCT app_code FROM wind_job_worker WHERE namespace = ? ORDER BY app_code",
                String.class, namespace, namespace, namespace);
    }

    public boolean replace(Job job, long expectedVersion) {
        WindJobDefinition definition = job.definition();
        return jdbc.update("UPDATE wind_job SET job_name = ?, enabled = ?, trigger_type = ?, definition = ?,"
                        + " version = ?, next_trigger_at = ?, buffered_trigger_at = ?" + BY_KEY + " AND version = ?",
                definition.name(), definition.enabled(), definition.trigger().type(),
                json.writeValueAsString(definition), job.version(), Millis.of(job.nextTriggerAt()),
                Millis.of(job.bufferedTriggerAt()), job.key().namespace(), job.key().appCode(),
                job.key().jobCode(), expectedVersion) == 1;
    }

    /**
     * 以扫描时的游标和版本竞争计划点。完成驱动的计划允许从空游标恢复。
     *
     * @param job  推进前的快照
     * @param plan 下一计划和缓冲
     * @return 本事务是否获得写入权
     */
    public boolean advance(Job job, Job.Plan plan) {
        String sql = "UPDATE wind_job SET next_trigger_at = ?, buffered_trigger_at = ?" + BY_KEY + " AND version = ?";
        if (job.nextTriggerAt() == null) {
            return jdbc.update(sql + " AND next_trigger_at IS NULL", Millis.of(plan.nextTriggerAt()),
                    Millis.of(plan.bufferedTriggerAt()), job.key().namespace(), job.key().appCode(),
                    job.key().jobCode(), job.version()) == 1;
        }
        return jdbc.update(sql + " AND next_trigger_at = ?", Millis.of(plan.nextTriggerAt()),
                Millis.of(plan.bufferedTriggerAt()), job.key().namespace(), job.key().appCode(),
                job.key().jobCode(), job.version(), job.nextTriggerAt().toEpochMilli()) == 1;
    }

    public void delete(JobKey key) {
        jdbc.update("DELETE FROM wind_job" + BY_KEY, key.namespace(), key.appCode(), key.jobCode());
    }

    public List<Job> findDue(Instant now, int limit) {
        return jdbc.query("SELECT " + COLUMNS + " FROM wind_job WHERE next_trigger_at <= ?"
                + " ORDER BY next_trigger_at, namespace, app_code, job_code LIMIT ?", mapper, now.toEpochMilli(), limit);
    }

    static String toContainsPattern(String keyword) {
        String lower = keyword.trim().toLowerCase(Locale.ROOT);
        StringBuilder pattern = new StringBuilder(lower.length() + 4);
        pattern.append('%');
        for (int i = 0; i < lower.length(); i++) {
            char ch = lower.charAt(i);
            if (ch == '!' || ch == '%' || ch == '_') {
                pattern.append('!');
            }
            pattern.append(ch);
        }
        pattern.append('%');
        return pattern.toString();
    }

    /**
     * 应用作用域内的任务定义统计摘要。
     *
     * @param totalJobs   任务定义总数
     * @param enabledJobs 已启用自动调度的任务数
     */
    public record JobStats(long totalJobs, long enabledJobs) {
        public static final JobStats EMPTY = new JobStats(0L, 0L);
    }
}
