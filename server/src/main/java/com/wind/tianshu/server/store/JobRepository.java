package com.wind.tianshu.server.store;

import com.wind.tianshu.core.client.WindJobView;
import com.wind.tianshu.core.definition.WindJobDefinition;
import com.wind.tianshu.server.domain.Job;
import com.wind.tianshu.server.domain.JobKey;
import org.jspecify.annotations.NullMarked;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.RowMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * 作业按应用隔离，改配比较版本，调度同时比较原计划时间。行锁只在调用方事务内有效。
 */
@NullMarked
public final class JobRepository {

    private static final String COLUMNS = "app_code, job_code, definition, version, next_trigger_at, buffered_trigger_at";
    private static final String BY_KEY = " WHERE app_code = ? AND job_code = ?";

    private final JdbcOperations jdbc;
    private final JsonMapper json;
    private final RowMapper<Job> mapper;

    JobRepository(JdbcOperations jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
        this.mapper = (rs, row) -> new Job(new JobKey(rs.getString("app_code"), rs.getString("job_code")),
                json.readValue(rs.getString("definition"), WindJobDefinition.class), rs.getLong("version"),
                Millis.readNullable(rs, "next_trigger_at"), Millis.readNullable(rs, "buffered_trigger_at"));
    }

    public void insert(Job job) {
        jdbc.update("INSERT INTO tianshu_job (" + COLUMNS + ") VALUES (?, ?, ?, ?, ?, ?)",
                job.key().appCode(), job.key().jobCode(), json.writeValueAsString(job.definition()),
                job.version(), Millis.of(job.nextTriggerAt()), Millis.of(job.bufferedTriggerAt()));
    }

    /**
     * 查找单个作业。涉及运行聚合的写操作须先锁定对应作业。
     *
     * @param key 应用内作业身份
     * @param lock 是否锁至事务结束
     * @return 当前定义与计划，不存在返回空
     */
    public Optional<Job> find(JobKey key, boolean lock) {
        String sql = "SELECT " + COLUMNS + " FROM tianshu_job" + BY_KEY;
        if (lock) {
            sql += " FOR UPDATE";
        }
        return jdbc.query(sql, mapper, key.appCode(), key.jobCode()).stream().findFirst();
    }

    public Page<WindJobView> list(String app, int page, int size) {
        return Page.select(jdbc, COLUMNS, "FROM tianshu_job WHERE app_code = ?", "job_code",
                (rs, row) -> mapper.mapRow(rs, row).view(), page, size, app);
    }

    public List<String> apps() {
        return jdbc.queryForList("SELECT DISTINCT app_code FROM tianshu_job"
                + " UNION SELECT DISTINCT app_code FROM tianshu_worker"
                + " UNION SELECT DISTINCT app_code FROM tianshu_run"
                + " UNION SELECT DISTINCT app_code FROM tianshu_audit ORDER BY app_code",
                String.class);
    }

    public boolean replace(Job job, long expectedVersion) {
        return jdbc.update("UPDATE tianshu_job SET definition = ?, version = ?, next_trigger_at = ?, buffered_trigger_at = ?"
                        + BY_KEY + " AND version = ?", json.writeValueAsString(job.definition()), job.version(),
                Millis.of(job.nextTriggerAt()), Millis.of(job.bufferedTriggerAt()), job.key().appCode(),
                job.key().jobCode(), expectedVersion) == 1;
    }

    /**
     * 以扫描时的游标和版本竞争计划点。完成驱动的计划允许从空游标恢复。
     *
     * @param job 推进前的快照
     * @param plan 下一计划和缓冲
     * @return 本事务是否获得写入权
     */
    public boolean advance(Job job, Job.Plan plan) {
        String sql = "UPDATE tianshu_job SET next_trigger_at = ?, buffered_trigger_at = ?" + BY_KEY + " AND version = ?";
        if (job.nextTriggerAt() == null) {
            return jdbc.update(sql + " AND next_trigger_at IS NULL", Millis.of(plan.nextTriggerAt()),
                    Millis.of(plan.bufferedTriggerAt()), job.key().appCode(), job.key().jobCode(), job.version()) == 1;
        }
        return jdbc.update(sql + " AND next_trigger_at = ?", Millis.of(plan.nextTriggerAt()), Millis.of(plan.bufferedTriggerAt()),
                job.key().appCode(), job.key().jobCode(), job.version(), job.nextTriggerAt().toEpochMilli()) == 1;
    }

    public void delete(JobKey key) {
        jdbc.update("DELETE FROM tianshu_job" + BY_KEY, key.appCode(), key.jobCode());
    }

    public List<Job> findDue(Instant now, int limit) {
        return jdbc.query("SELECT " + COLUMNS + " FROM tianshu_job WHERE next_trigger_at <= ?"
                + " ORDER BY next_trigger_at, app_code, job_code LIMIT ?", mapper, now.toEpochMilli(), limit);
    }
}
