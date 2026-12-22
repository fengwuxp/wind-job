package com.wind.tianshu.jdbc;

import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.query.JobRunQuery;
import com.wind.tianshu.spi.JobRunRecovery;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.core.JacksonException;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.wind.tianshu.jdbc.JdbcStoreDatabase.firstOrNull;
import static com.wind.tianshu.jdbc.JdbcValueCodec.cursor;
import static com.wind.tianshu.jdbc.JdbcValueCodec.identity;
import static com.wind.tianshu.jdbc.JdbcValueCodec.nanos;
import static com.wind.tianshu.jdbc.JdbcValueCodec.readJobKey;
import static com.wind.tianshu.jdbc.JdbcValueCodec.seconds;
import static com.wind.tianshu.jdbc.JdbcValueCodec.text;
import static com.wind.tianshu.jdbc.JdbcValueCodec.time;

/**
 * 运行快照、历史分页与同任务准入查询。先从关系行定位运行，再核对快照，候选页的坏记录不影响其他运行。
 *
 * @author wuxp
 * @since 2026-12-21
 */
@NullMarked
final class JdbcRunRepository {

    private static final String RUN_COLUMNS = "run_id,application,job_name,snapshot,state,version,cancel_second,cancel_nano";

    private final JdbcTemplate jdbc;

    private final JdbcValueCodec codec;

    JdbcRunRepository(JdbcTemplate jdbc, JdbcValueCodec codec) {
        this.jdbc = jdbc;
        this.codec = codec;
    }

    @Nullable JobRun find(String id) {
        return firstOrNull(jdbc.query("SELECT " + RUN_COLUMNS + " FROM t_tianshu_run WHERE run_id=?", this::mapRun, identity(id)));
    }

    /** 借助不可变的归属链定位回报所属运行，写入前仍须锁定任务并重读运行状态。 */
    @Nullable JobRun findReportedRun(String attemptId) {
        return firstOrNull(jdbc.query("SELECT r.run_id,r.application,r.job_name,r.snapshot,r.state,r.version,r.cancel_second,r.cancel_nano FROM t_tianshu_attempt a "
                + "JOIN t_tianshu_work w ON w.work_id=a.work_id JOIN t_tianshu_run r ON r.run_id=w.run_id "
                + "WHERE a.attempt_id=?", this::mapRun, identity(attemptId)));
    }

    void insert(JobRun value) {
        jdbc.update("INSERT INTO t_tianshu_run(run_id,application,job_name,state,version,cancel_second,cancel_nano,sharded,snapshot,accepted_second,accepted_nano) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                identity(value.runId()), identity(value.jobKey().application()), identity(value.jobKey().name()), value.state().name(), value.version(),
                seconds(value.cancelRequestedAt()), nanos(value.cancelRequestedAt()), value.sharding() != null, codec.write(value), value.acceptedAt().getEpochSecond(), value.acceptedAt().getNano());
    }

    JobRun save(JobRun run, JobRunState state, @Nullable Instant cancelRequestedAt) {
        JobRun result = new JobRun(run.runId(), run.jobKey(), run.definitionVersion(), run.handlerKey(), run.parameters(), run.executionPolicy(),
                run.triggerId(), run.scheduledAt(), run.acceptedAt(), state, cancelRequestedAt, run.version() + 1, run.sharding(), run.handlerCapability(),
                run.schedule(), run.trigger(), run.sourceRunId());
        save(result);
        return result;
    }

    private void save(JobRun value) {
        jdbc.update("UPDATE t_tianshu_run SET state=?,version=?,cancel_second=?,cancel_nano=? WHERE run_id=?",
                value.state().name(), value.version(), seconds(value.cancelRequestedAt()), nanos(value.cancelRequestedAt()), identity(value.runId()));
    }

    List<JobRunRecovery.Candidate> queryRecoveryCandidates(@Nullable String afterRunId, int limit) {
        return List.copyOf(jdbc.query("SELECT " + RUN_COLUMNS + " FROM t_tianshu_run WHERE state='OPEN' AND run_id>? ORDER BY run_id LIMIT ?",
                (rs, row) -> recoveryCandidate(rs), cursor(afterRunId), limit));
    }

    List<JobRun> query(JobKey key, @Nullable String afterRunId, int limit) {
        return List.copyOf(jdbc.query("SELECT " + RUN_COLUMNS + " FROM t_tianshu_run WHERE application=? AND job_name=? AND run_id>? ORDER BY run_id LIMIT ?",
                this::mapRun, identity(key.application()), identity(key.name()), cursor(afterRunId), limit));
    }

    List<JobRun> queryRecent(JobRunQuery query) {
        StringBuilder sql = new StringBuilder("SELECT " + RUN_COLUMNS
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
        return List.copyOf(jdbc.query(sql.toString(), this::mapRun, parameters.toArray()));
    }

    /** 新领取的同一运行每页解析一次。只跳过已定位的坏快照，恢复扫描会持续报告；重放仍须完整核对原批次。 */
    Map<String, JobRun> candidateRuns(List<JobWorkItem> page) {
        Object[] ids = page.stream().map(JobWorkItem::runId).distinct().map(JdbcValueCodec::identity).toArray();
        String placeholders = String.join(",", Collections.nCopies(ids.length, "?"));
        var runs = jdbc.query("SELECT " + RUN_COLUMNS + " FROM t_tianshu_run WHERE run_id IN (" + placeholders + ")",
                (rs, row) -> recoveryCandidate(rs), ids);
        if (runs.size() != ids.length) {
            throw new SchedulerException(SchedulerError.NOT_FOUND, "领取候选所属运行不存在");
        }
        Map<String, JobRun> result = new HashMap<>();
        for (var candidate : runs) {
            try {
                result.put(candidate.runId(), candidate.load());
            } catch (SchedulerException failure) {
                if (failure.getError() != SchedulerError.STATE_CONFLICT) {
                    throw failure;
                }
            }
        }
        return result;
    }

    boolean hasOpenRun(JobKey key) {
        return exists("SELECT COUNT(*) FROM t_tianshu_run WHERE application=? AND job_name=? AND state='OPEN'",
                identity(key.application()), identity(key.name()));
    }

    boolean hasBlockingExecution(JobRun run, Instant now) {
        if (run.sharding() != null) {
            return hasUnfinishedRun(run.jobKey(), run.runId());
        }
        return hasUnsafeExecution(run.jobKey(), run.runId(), now);
    }

    /** 正式路径只阻挡未收尾轮次/授权，旧任意工作保留未核实风险门禁。 */
    boolean hasUnfinishedRun(JobKey key, @Nullable String excluded) {
        return exists("SELECT COUNT(*) FROM t_tianshu_run r WHERE r.application=? AND r.job_name=? AND r.run_id<>? AND "
                + "(r.state='OPEN' OR EXISTS(SELECT 1 FROM t_tianshu_work w WHERE w.run_id=r.run_id AND "
                + "((r.sharded=FALSE AND w.unresolved=TRUE) OR EXISTS(SELECT 1 FROM t_tianshu_attempt a WHERE a.work_id=w.work_id AND a.state IN ('ACTIVE','GRANTED')))))",
                identity(key.application()), identity(key.name()), cursor(excluded));
    }

    boolean hasUnsafeExecution(JobKey key, @Nullable String excluded, Instant now) {
        return exists("SELECT COUNT(*) FROM t_tianshu_run r JOIN t_tianshu_work w ON w.run_id=r.run_id WHERE r.application=? AND r.job_name=? AND r.run_id<>? "
                + "AND (w.unresolved=TRUE OR EXISTS(SELECT 1 FROM t_tianshu_attempt a WHERE a.work_id=w.work_id AND a.state IN ('ACTIVE','GRANTED') AND "
                + "(a.lease_second<? OR (a.lease_second=? AND a.lease_nano<=?) OR a.deadline_second<? OR (a.deadline_second=? AND a.deadline_nano<=?))))",
                identity(key.application()), identity(key.name()), cursor(excluded), now.getEpochSecond(), now.getEpochSecond(), now.getNano(), now.getEpochSecond(), now.getEpochSecond(), now.getNano());
    }

    private boolean exists(String sql, Object... parameters) {
        return jdbc.queryForObject(sql, Long.class, parameters) != 0;
    }

    private JobRun mapRun(ResultSet rs, int row) throws SQLException {
        return recoveryCandidate(rs).load();
    }

    /** 只携带本行的值离开事务。单条解析失败可以定位，查询或连接故障仍使整页失败。 */
    private JobRunRecovery.Candidate recoveryCandidate(ResultSet rs) throws SQLException {
        String id = text(rs.getBytes("run_id"));
        JobKey key = readJobKey(rs);
        String snapshot = rs.getString("snapshot");
        JobRunState state = JobRunState.valueOf(rs.getString("state"));
        Instant cancelled = time(rs, "cancel");
        long version = rs.getLong("version");
        JdbcValueCodec decoder = codec;
        return new JobRunRecovery.Candidate(key, id, () -> readRun(decoder, snapshot, state, cancelled, version));
    }

    private static JobRun readRun(JdbcValueCodec decoder, String snapshot, JobRunState state, @Nullable Instant cancelled, long version) {
        JobRun frozen;
        try {
            frozen = decoder.read(snapshot, JobRun.class);
        } catch (JacksonException failure) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "运行快照无法解析", failure);
        }
        if (frozen == null || frozen.executionPolicy() == null || frozen.acceptedAt() == null || frozen.scheduledAt() == null) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "运行快照缺少执行策略或调度时间");
        }
        if (frozen.handlerKey() == null || frozen.parameters() == null) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "运行快照缺少处理器或业务输入");
        }
        return new JobRun(frozen.runId(), frozen.jobKey(), frozen.definitionVersion(), frozen.handlerKey(), frozen.parameters(), frozen.executionPolicy(),
                frozen.triggerId(), frozen.scheduledAt(), frozen.acceptedAt(), state, cancelled, version, frozen.sharding(),
                frozen.handlerCapability(), frozen.schedule(), frozen.trigger(), frozen.sourceRunId());
    }
}
