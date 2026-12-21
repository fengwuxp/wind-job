package com.wind.tianshu.jdbc;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.support.ScheduleTransitions.Fire;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.JdbcTemplate;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;

import static com.wind.tianshu.jdbc.JdbcStoreDatabase.firstOrNull;
import static com.wind.tianshu.jdbc.JdbcValueCodec.cursor;
import static com.wind.tianshu.jdbc.JdbcValueCodec.identity;
import static com.wind.tianshu.jdbc.JdbcValueCodec.nanos;
import static com.wind.tianshu.jdbc.JdbcValueCodec.readJobKey;
import static com.wind.tianshu.jdbc.JdbcValueCodec.seconds;
import static com.wind.tianshu.jdbc.JdbcValueCodec.time;

/**
 * 任务定义与计划游标共用任务行。按到期时间筛选候选，受理和推进由调用方在任务锁内裁决。
 *
 * @author wuxp
 * @since 2026-12-21
 */
@NullMarked
final class JdbcJobRepository {

    private static final String JOB_COLUMNS = "application,job_name,snapshot,state,version";

    private final JdbcTemplate jdbc;

    private final JdbcValueCodec codec;

    JdbcJobRepository(JdbcTemplate jdbc, JdbcValueCodec codec) {
        this.jdbc = jdbc;
        this.codec = codec;
    }

    @Nullable JobDefinition find(JobKey key) {
        return firstOrNull(jdbc.query("SELECT " + JOB_COLUMNS + " FROM t_tianshu_job WHERE application=? AND job_name=?", this::mapJob, identity(key.application()), identity(key.name())));
    }

    void insert(JobDefinition value) {
        identity(value.handlerKey());
        jdbc.update("INSERT INTO t_tianshu_job(application,job_name,state,version,snapshot) VALUES(?,?,?,?,?)",
                identity(value.key().application()), identity(value.key().name()), value.state().name(), value.version(), codec.write(value));
    }

    void save(JobDefinition value) {
        identity(value.handlerKey());
        jdbc.update("UPDATE t_tianshu_job SET state=?,version=?,snapshot=? WHERE application=? AND job_name=?",
                value.state().name(), value.version(), codec.write(value), identity(value.key().application()), identity(value.key().name()));
    }

    List<JobDefinition> query(String application, @Nullable String afterName, int limit) {
        return List.copyOf(jdbc.query("SELECT " + JOB_COLUMNS + " FROM t_tianshu_job WHERE application=? AND job_name>? ORDER BY job_name LIMIT ?",
                this::mapJob, identity(application), cursor(afterName), limit));
    }

    List<JobDefinition> queryDue(@Nullable JobKey afterKey, int limit, Instant now) {
        byte[] app = new byte[0];
        byte[] name = new byte[0];
        if (afterKey != null) {
            app = identity(afterKey.application());
            name = identity(afterKey.name());
        }
        return List.copyOf(jdbc.query("SELECT " + JOB_COLUMNS + " FROM t_tianshu_job WHERE state='ENABLED' "
                + "AND (pending_json IS NOT NULL OR next_second<? OR (next_second=? AND next_nano<=?)) "
                + "AND (application>? OR (application=? AND job_name>?)) ORDER BY application,job_name LIMIT ?",
                this::mapJob, now.getEpochSecond(), now.getEpochSecond(), now.getNano(), app, app, name, limit));
    }

    @Nullable Instant nextAt(JobKey key) {
        return firstOrNull(jdbc.query("SELECT next_second,next_nano FROM t_tianshu_job WHERE application=? AND job_name=?",
                (rs, row) -> time(rs, "next"), identity(key.application()), identity(key.name())));
    }

    @Nullable Fire pending(JobKey key) {
        return firstOrNull(jdbc.query("SELECT pending_json FROM t_tianshu_job WHERE application=? AND job_name=?", (rs, row) -> {
            String value = rs.getString(1);
            return value == null ? null : codec.read(value, Fire.class);
        }, identity(key.application()), identity(key.name())));
    }

    void schedule(JobKey key, @Nullable Instant next, @Nullable Fire pending) {
        String json = null;
        if (pending != null) {
            json = codec.write(pending);
        }
        jdbc.update("UPDATE t_tianshu_job SET next_second=?,next_nano=?,pending_json=? WHERE application=? AND job_name=?",
                seconds(next), nanos(next), json, identity(key.application()), identity(key.name()));
    }

    private JobDefinition mapJob(ResultSet rs, int row) throws SQLException {
        JobDefinition frozen = codec.read(rs.getString("snapshot"), JobDefinition.class);
        if (frozen == null || !readJobKey(rs).equals(frozen.key())) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "任务定义快照与持久身份不一致");
        }
        return new JobDefinition(frozen.key(), frozen.handlerKey(), frozen.parameters(), frozen.executionPolicy(),
                JobDefinitionState.valueOf(rs.getString("state")), rs.getLong("version"), frozen.sharding(), frozen.handlerCapability(), frozen.schedule());
    }
}
