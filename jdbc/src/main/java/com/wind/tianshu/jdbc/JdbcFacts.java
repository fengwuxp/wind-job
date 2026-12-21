package com.wind.tianshu.jdbc;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.WorkerStatus;
import com.wind.tianshu.model.WorkerObservation;
import com.wind.tianshu.spi.JobRunRecovery;
import com.wind.tianshu.spi.model.AttemptOwner;
import com.wind.tianshu.support.ScheduleTransitions.Fire;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import tools.jackson.core.JacksonException;
import tools.jackson.core.json.JsonWriteFeature;
import tools.jackson.databind.json.JsonMapper;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** 固定关系映射：SQL 列维护查询与可变状态，JSON 保存配置和原请求；不提供通用记录仓库。 */
@NullMarked
final class JdbcFacts {
    final JdbcTemplate jdbc;

    final JsonMapper mapper;

    final RowMapper<JobDefinition> jobRow = (rs, row) -> {
        JobDefinition frozen = read(rs.getString("snapshot"), JobDefinition.class);
        if (frozen == null || !jobKey(rs).equals(frozen.key())) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "任务定义快照与持久身份不一致");
        }
        return new JobDefinition(frozen.key(), frozen.handlerKey(), frozen.parameters(), frozen.executionPolicy(),
                JobDefinitionState.valueOf(rs.getString("state")), rs.getLong("version"), frozen.sharding(), frozen.handlerCapability(), frozen.schedule());
    };

    final RowMapper<JobRun> runRow = (rs, row) -> recoveryCandidate(rs).load();

    final RowMapper<JobWorkItem> workRow = (rs, row) -> {
        JobWorkItem frozen = read(rs.getString("snapshot"), JobWorkItem.class);
        if (frozen == null || !text(rs.getBytes("work_id")).equals(frozen.workItemId())
                || !text(rs.getBytes("run_id")).equals(frozen.runId()) || !text(rs.getBytes("work_key")).equals(frozen.workKey())) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "工作快照与持久归属不一致");
        }
        Integer shard = frozen.shard() == null ? null : frozen.shard().index();
        if (!Objects.equals(shard, rs.getObject("shard_index", Integer.class))) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "工作快照与持久片号不一致");
        }
        return new JobWorkItem(frozen.workItemId(), frozen.runId(), frozen.workKey(), frozen.parameters(),
                JobWorkItemState.valueOf(rs.getString("state")), nullableText(rs.getBytes("current_attempt")), rs.getBoolean("unresolved"),
                Instant.ofEpochSecond(rs.getLong("available_second"), rs.getInt("available_nano")), rs.getLong("version"), frozen.shard());
    };

    final RowMapper<ExecutionAttempt> attemptRow = (rs, row) -> {
        ExecutionAttempt frozen = readAttempt(rs);
        return new ExecutionAttempt(frozen.attemptId(), frozen.workItemId(), frozen.attemptNumber(), frozen.workerId(),
                ExecutionAttemptState.valueOf(rs.getString("state")), frozen.claimedAt(),
                Instant.ofEpochSecond(rs.getLong("lease_second"), rs.getInt("lease_nano")),
                Instant.ofEpochSecond(rs.getLong("deadline_second"), rs.getInt("deadline_nano")), time(rs, "finished"),
                nullableJson(rs.getString("detail")), nullableText(rs.getBytes("start_request")));
    };

    static final String JOB_COLUMNS = "application,job_name,snapshot,state,version";
    static final String RUN_COLUMNS = "run_id,application,job_name,snapshot,state,version,cancel_second,cancel_nano";
    static final String WORK_COLUMNS = "work_id,run_id,work_key,shard_index,snapshot,state,version,current_attempt,unresolved,available_second,available_nano";
    static final String ATTEMPT_COLUMNS = "attempt_id,work_id,worker_id,attempt_number,snapshot,state,lease_second,lease_nano,deadline_second,deadline_nano,finished_second,finished_nano,start_request,detail";

    JdbcFacts(JdbcTemplate jdbc, JsonMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper.rebuild().enable(JsonWriteFeature.ESCAPE_NON_ASCII).build();
    }

    static <T> T required(@Nullable T value) {
        if (value == null) {
            throw new SchedulerException(SchedulerError.NOT_FOUND, "指定对象不存在");
        }
        return value;
    }

    private static JobKey jobKey(ResultSet rs) throws SQLException {
        return new JobKey(text(rs.getBytes("application")), text(rs.getBytes("job_name")));
    }

    static byte[] identity(String value) {
        return identity(value, 256);
    }

    static byte[] identity(String value, int limit) {
        if (value.length() > limit) {
            throw new SchedulerException(SchedulerError.REQUEST_CONFLICT, "存储身份超过长度限制");
        }
        byte[] result = new byte[value.length() * 2];
        for (int i = 0; i < value.length(); i++) {
            result[i * 2] = (byte)(value.charAt(i) >>> 8);
            result[i * 2 + 1] = (byte)value.charAt(i);
        }
        return result;
    }

    static String text(byte[] bytes) {
        char[] result = new char[bytes.length / 2];
        for (int i = 0; i < result.length; i++) {
            result[i] = (char)(((bytes[i * 2] & 255) << 8) | (bytes[i * 2 + 1] & 255));
        }
        return new String(result);
    }

    static @Nullable String nullableText(byte @Nullable [] bytes) {
        return bytes == null ? null : text(bytes);
    }

    static byte @Nullable [] nullableIdentity(@Nullable String value) {
        return value == null ? null : identity(value);
    }

    static @Nullable Long seconds(@Nullable Instant value) {
        return value == null ? null : value.getEpochSecond();
    }

    static @Nullable Integer nanos(@Nullable Instant value) {
        return value == null ? null : value.getNano();
    }

    static @Nullable Instant time(ResultSet rows, String prefix) throws SQLException {
        Long second = rows.getObject(prefix + "_second", Long.class);
        if (second == null) {
            return null;
        }
        return Instant.ofEpochSecond(second, rows.getInt(prefix + "_nano"));
    }

    String json(Object value) {
        return mapper.writeValueAsString(value);
    }

    <T> T read(String value, Class<T> type) {
        return mapper.readValue(value, type);
    }

    private @Nullable String nullableJson(@Nullable String value) {
        return value == null ? null : read(value, String.class);
    }

    <T> @Nullable T one(List<T> values) {
        return values.isEmpty() ? null : values.getFirst();
    }

    @Nullable JobDefinition job(JobKey key) {
        return one(jdbc.query("SELECT " + JOB_COLUMNS + " FROM t_tianshu_job WHERE application=? AND job_name=?", jobRow, identity(key.application()), identity(key.name())));
    }

    void insertJob(JobDefinition value) {
        identity(value.handlerKey());
        jdbc.update("INSERT INTO t_tianshu_job(application,job_name,state,version,snapshot) VALUES(?,?,?,?,?)",
                identity(value.key().application()), identity(value.key().name()), value.state().name(), value.version(), json(value));
    }

    void saveJob(JobDefinition value) {
        identity(value.handlerKey());
        jdbc.update("UPDATE t_tianshu_job SET state=?,version=?,snapshot=? WHERE application=? AND job_name=?",
                value.state().name(), value.version(), json(value), identity(value.key().application()), identity(value.key().name()));
    }

    @Nullable JobRun run(String id) {
        return one(jdbc.query("SELECT " + RUN_COLUMNS + " FROM t_tianshu_run WHERE run_id=?", runRow, identity(id)));
    }

    /** 只携带本行的值离开事务。单条解析失败可以定位，查询或连接故障仍使整页失败。 */
    JobRunRecovery.Candidate recoveryCandidate(ResultSet rs) throws SQLException {
        String id = text(rs.getBytes("run_id"));
        JobKey key = jobKey(rs);
        String snapshot = rs.getString("snapshot");
        JobRunState state = JobRunState.valueOf(rs.getString("state"));
        Instant cancelled = time(rs, "cancel");
        long version = rs.getLong("version");
        JsonMapper decoder = mapper;
        return new JobRunRecovery.Candidate(key, id, () -> readRun(decoder, snapshot, state, cancelled, version));
    }

    private static JobRun readRun(JsonMapper mapper, String snapshot, JobRunState state, @Nullable Instant cancelled, long version) {
        JobRun frozen;
        try {
            frozen = mapper.readValue(snapshot, JobRun.class);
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

    /** 新领取的同一运行每页解析一次。只跳过已定位的坏快照，恢复扫描会持续报告；重放仍须完整核对原批次。 */
    Map<String, JobRun> candidateRuns(List<JobWorkItem> page) {
        Object[] ids = page.stream().map(JobWorkItem::runId).distinct().map(JdbcFacts::identity).toArray();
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

    void insertRun(JobRun value) {
        jdbc.update("INSERT INTO t_tianshu_run(run_id,application,job_name,state,version,cancel_second,cancel_nano,sharded,snapshot,accepted_second,accepted_nano) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                identity(value.runId()), identity(value.jobKey().application()), identity(value.jobKey().name()), value.state().name(), value.version(),
                seconds(value.cancelRequestedAt()), nanos(value.cancelRequestedAt()), value.sharding() != null, json(value), value.acceptedAt().getEpochSecond(), value.acceptedAt().getNano());
    }

    JobRun saveRun(JobRun run, JobRunState state, @Nullable Instant cancelRequestedAt) {
        JobRun result = new JobRun(run.runId(), run.jobKey(), run.definitionVersion(), run.handlerKey(), run.parameters(), run.executionPolicy(),
                run.triggerId(), run.scheduledAt(), run.acceptedAt(), state, cancelRequestedAt, run.version() + 1, run.sharding(), run.handlerCapability(),
                run.schedule(), run.trigger(), run.sourceRunId());
        saveRun(result);
        return result;
    }

    List<JobWorkItem> works(String runId) {
        return jdbc.query("SELECT " + WORK_COLUMNS + " FROM t_tianshu_work WHERE run_id=? ORDER BY work_id", workRow, identity(runId));
    }

    private void saveRun(JobRun value) {
        jdbc.update("UPDATE t_tianshu_run SET state=?,version=?,cancel_second=?,cancel_nano=? WHERE run_id=?",
                value.state().name(), value.version(), seconds(value.cancelRequestedAt()), nanos(value.cancelRequestedAt()), identity(value.runId()));
    }

    @Nullable JobWorkItem work(String id) {
        return one(jdbc.query("SELECT " + WORK_COLUMNS + " FROM t_tianshu_work WHERE work_id=?", workRow, identity(id)));
    }

    void insertWork(JobWorkItem value) {
        Integer shard = null;
        if (value.shard() != null) {
            shard = value.shard().index();
        }
        jdbc.update("INSERT INTO t_tianshu_work(work_id,run_id,work_key,shard_index,state,version,current_attempt,unresolved,available_second,available_nano,snapshot) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                identity(value.workItemId()), identity(value.runId()), identity(value.workKey()), shard, value.state().name(), value.version(), nullableIdentity(value.currentAttemptId()),
                value.unresolvedExecution(), value.availableAt().getEpochSecond(), value.availableAt().getNano(), json(value));
    }

    void saveWork(JobWorkItem value) {
        jdbc.update("UPDATE t_tianshu_work SET state=?,version=?,current_attempt=?,unresolved=?,available_second=?,available_nano=? WHERE work_id=?",
                value.state().name(), value.version(), nullableIdentity(value.currentAttemptId()), value.unresolvedExecution(), value.availableAt().getEpochSecond(), value.availableAt().getNano(), identity(value.workItemId()));
    }

    @Nullable ExecutionAttempt attempt(String id) {
        return one(jdbc.query("SELECT " + ATTEMPT_COLUMNS + " FROM t_tianshu_attempt WHERE attempt_id=?", attemptRow, identity(id)));
    }

    /** 锁定任务、推进授权和查询历史均须先确认快照属于所读的尝试，不能沿错配身份更新另一片。 */
    private ExecutionAttempt readAttempt(ResultSet rs) throws SQLException {
        try {
            ExecutionAttempt attempt = mapper.readValue(rs.getString("snapshot"), ExecutionAttempt.class);
            if (attempt == null || attempt.claimedAt() == null) {
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "缺少执行尝试或原领取时间");
            }
            if (!text(rs.getBytes("attempt_id")).equals(attempt.attemptId())
                    || !text(rs.getBytes("work_id")).equals(attempt.workItemId())
                    || !text(rs.getBytes("worker_id")).equals(attempt.workerId())
                    || rs.getInt("attempt_number") != attempt.attemptNumber()) {
                throw new SchedulerException(SchedulerError.STATE_CONFLICT, "尝试快照与执行归属不一致");
            }
            return attempt;
        } catch (JacksonException failure) {
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "执行尝试快照无法读取", failure);
        }
    }

    /** 领取时间仅保存在尝试快照中。归属沿原外键读取，不依赖当前尝试指针或工作、运行的业务快照。 */
    @Nullable AttemptOwner attemptOwner(String attemptId) {
        return one(jdbc.query("SELECT a.attempt_id,a.work_id,a.worker_id,a.attempt_number,a.snapshot,w.run_id,r.application,r.job_name "
                + "FROM t_tianshu_attempt a JOIN t_tianshu_work w ON w.work_id=a.work_id "
                + "JOIN t_tianshu_run r ON r.run_id=w.run_id WHERE a.attempt_id=?", (rs, row) -> {
            ExecutionAttempt attempt = readAttempt(rs);
            return new AttemptOwner(jobKey(rs), text(rs.getBytes("run_id")), attempt.workItemId(), attempt.attemptId(), attempt.workerId(), attempt.claimedAt());
        }, identity(attemptId)));
    }

    void insertAttempt(ExecutionAttempt value) {
        jdbc.update("INSERT INTO t_tianshu_attempt(attempt_id,work_id,attempt_number,worker_id,state,lease_second,lease_nano,deadline_second,deadline_nano,finished_second,finished_nano,start_request,detail,snapshot) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                identity(value.attemptId()), identity(value.workItemId()), value.attemptNumber(), identity(value.workerId(), 512), value.state().name(),
                value.leaseExpiresAt().getEpochSecond(), value.leaseExpiresAt().getNano(), value.deadlineAt().getEpochSecond(), value.deadlineAt().getNano(),
                seconds(value.finishedAt()), nanos(value.finishedAt()), nullableIdentity(value.startRequestId()), nullableWrite(value.detail()), json(value));
    }

    void saveAttempt(ExecutionAttempt value) {
        jdbc.update("UPDATE t_tianshu_attempt SET state=?,lease_second=?,lease_nano=?,finished_second=?,finished_nano=?,start_request=?,detail=? WHERE attempt_id=?",
                value.state().name(), value.leaseExpiresAt().getEpochSecond(), value.leaseExpiresAt().getNano(), seconds(value.finishedAt()), nanos(value.finishedAt()),
                nullableIdentity(value.startRequestId()), nullableWrite(value.detail()), identity(value.attemptId()));
    }

    private @Nullable String nullableWrite(@Nullable String value) {
        return value == null ? null : json(value);
    }

    @Nullable HandlerCapability handler(String app, String handler) {
        return one(jdbc.query("SELECT capability FROM t_tianshu_handler WHERE application=? AND handler_key=?",
                (rs, row)->read(rs.getString(1), HandlerCapability.class), identity(app), identity(handler)));
    }

    void insertHandler(String app, String handler, HandlerCapability value) {
        identity(value.contractId());
        jdbc.update("INSERT INTO t_tianshu_handler(application,handler_key,capability) VALUES(?,?,?)", identity(app), identity(handler), json(value));
    }

    @Nullable WorkerStatus worker(String app, String id) {
        return one(jdbc.query("SELECT status FROM t_tianshu_worker WHERE application=? AND worker_id=?",
                (rs, row)->read(rs.getString(1), WorkerStatus.class), identity(app), identity(id, 512)));
    }

    void putWorker(WorkerStatus value, Instant time, boolean exists) {
        value.handlerCapabilities().forEach((handler, capability)-> {
            identity(handler);
            identity(capability.contractId());
        });
        if (exists) {
            jdbc.update("UPDATE t_tianshu_worker SET status=?,observed_second=?,observed_nano=? WHERE application=? AND worker_id=?",
                    json(value), time.getEpochSecond(), time.getNano(), identity(value.application()), identity(value.workerId(), 512));
        } else {
            jdbc.update("INSERT INTO t_tianshu_worker(status,observed_second,observed_nano,application,worker_id) VALUES(?,?,?,?,?)",
                    json(value), time.getEpochSecond(), time.getNano(), identity(value.application()), identity(value.workerId(), 512));
        }
    }

    <T> @Nullable T receipt(String operation, String key, Class<T> type) {
        return one(jdbc.query("SELECT receipt FROM t_tianshu_request WHERE operation=? AND request_key=?",
                (rs, row)->read(rs.getString(1), type), operation, identity(key, 2048)));
    }

    void insertReceipt(String operation, String key, String target, long version, Object value) {
        jdbc.update("INSERT INTO t_tianshu_request(operation,request_key,target_key,result_version,receipt) VALUES(?,?,?,?,?)",
                operation, identity(key, 2048), identity(target, 1024), version, json(value));
    }

    @Nullable Instant nextAt(JobKey key) {
        return one(jdbc.query("SELECT next_second,next_nano FROM t_tianshu_job WHERE application=? AND job_name=?",
                (rs, row)->time(rs, "next"), identity(key.application()), identity(key.name())));
    }

    @Nullable Fire pending(JobKey key) {
        return one(jdbc.query("SELECT pending_json FROM t_tianshu_job WHERE application=? AND job_name=?", (rs, row)->{
            String value = rs.getString(1);
            return value == null ? null : read(value, Fire.class);
        }, identity(key.application()), identity(key.name())));
    }

    void schedule(JobKey key, @Nullable Instant next, @Nullable Fire pending) {
        String json = null;
        if (pending != null) {
            json = json(pending);
        }
        jdbc.update("UPDATE t_tianshu_job SET next_second=?,next_nano=?,pending_json=? WHERE application=? AND job_name=?",
                seconds(next), nanos(next), json, identity(key.application()), identity(key.name()));
    }
}
