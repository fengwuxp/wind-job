package com.wind.tianshu.server.store;

import com.wind.tianshu.server.domain.Job;
import com.wind.tianshu.server.domain.JobKey;
import org.jspecify.annotations.NullMarked;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * 任务定义的持久化。更新与删除以版本为条件，成功后版本加 1。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public final class JobRepository {

    private static final String COLUMNS = "app, name, config, enabled, next_fire_at, version";

    private final JdbcTemplate jdbc;

    private final ConfigCodec codec;

    private final RowMapper<Job> mapper;

    public JobRepository(JdbcTemplate jdbc, ConfigCodec codec) {
        this.jdbc = jdbc;
        this.codec = codec;
        this.mapper = (rs, rowNum) -> new Job(new JobKey(rs.getString("app"), rs.getString("name")),
                codec.read(rs.getString("config")), rs.getBoolean("enabled"), Millis.readNullable(rs, "next_fire_at"),
                rs.getLong("version"));
    }

    /**
     * @param job 新任务
     * @param now 当前时刻
     * @throws org.springframework.dao.DuplicateKeyException 任务已存在
     */
    public void insert(Job job, Instant now) {
        jdbc.update("INSERT INTO tianshu_job (" + COLUMNS + ", created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                job.key().app(), job.key().name(), codec.write(job.config()), job.enabled(),
                Millis.of(job.nextFireTime()), job.version(), now.toEpochMilli(), now.toEpochMilli());
    }

    public Optional<Job> find(JobKey key) {
        return jdbc.query("SELECT " + COLUMNS + " FROM tianshu_job WHERE app = ? AND name = ?", mapper,
                key.app(), key.name()).stream().findFirst();
    }

    public List<Job> list(String app) {
        return jdbc.query("SELECT " + COLUMNS + " FROM tianshu_job WHERE app = ? ORDER BY name", mapper, app);
    }

    /**
     * 以 {@code job.version()} 为条件写入配置、启用状态与下一个计划时刻。
     *
     * @param job 更新后的任务，版本为更新前读到的版本
     * @param now 当前时刻
     * @return 条件满足并写入时为 {@code true}
     */
    public boolean update(Job job, Instant now) {
        int rows = jdbc.update("UPDATE tianshu_job SET config = ?, enabled = ?, next_fire_at = ?, version = version + 1,"
                        + " updated_at = ? WHERE app = ? AND name = ? AND version = ?",
                codec.write(job.config()), job.enabled(), Millis.of(job.nextFireTime()), now.toEpochMilli(),
                job.key().app(), job.key().name(), job.version());
        return rows == 1;
    }

    /**
     * @param key     任务身份
     * @param version 期望版本
     * @return 条件满足并删除时为 {@code true}
     */
    public boolean delete(JobKey key, long version) {
        return jdbc.update("DELETE FROM tianshu_job WHERE app = ? AND name = ? AND version = ?",
                key.app(), key.name(), version) == 1;
    }

    /**
     * @param now   当前时刻
     * @param limit 最多返回条数
     * @return 已到计划时刻的启用任务，按计划时刻排序
     */
    public List<Job> findDue(Instant now, int limit) {
        return jdbc.query("SELECT " + COLUMNS + " FROM tianshu_job WHERE enabled = TRUE AND next_fire_at <= ?"
                + " ORDER BY next_fire_at LIMIT ?", mapper, now.toEpochMilli(), limit);
    }
}
