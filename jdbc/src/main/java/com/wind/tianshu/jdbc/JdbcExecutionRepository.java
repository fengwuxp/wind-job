package com.wind.tianshu.jdbc;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.spi.model.AttemptOwner;
import com.wind.tianshu.spi.model.ExecutionAssignment;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.core.JacksonException;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

import static com.wind.tianshu.jdbc.JdbcStoreDatabase.firstOrNull;
import static com.wind.tianshu.jdbc.JdbcValueCodec.cursor;
import static com.wind.tianshu.jdbc.JdbcValueCodec.identity;
import static com.wind.tianshu.jdbc.JdbcValueCodec.nanos;
import static com.wind.tianshu.jdbc.JdbcValueCodec.nullableIdentity;
import static com.wind.tianshu.jdbc.JdbcValueCodec.nullableText;
import static com.wind.tianshu.jdbc.JdbcValueCodec.readJobKey;
import static com.wind.tianshu.jdbc.JdbcValueCodec.seconds;
import static com.wind.tianshu.jdbc.JdbcValueCodec.text;
import static com.wind.tianshu.jdbc.JdbcValueCodec.time;

/**
 * 工作与尝试的持久读写。统一核对分片和授权归属，保留历史尝试并按调用方给出的时间、容量读取就绪候选。
 *
 * @author wuxp
 * @since 2026-12-21
 */
@NullMarked
final class JdbcExecutionRepository {

    private static final String WORK_COLUMNS = "work_id,run_id,work_key,shard_index,snapshot,state,version,current_attempt,unresolved,available_second,available_nano";
    private static final String ATTEMPT_COLUMNS = "attempt_id,work_id,worker_id,attempt_number,snapshot,state,lease_second,lease_nano,deadline_second,deadline_nano,finished_second,finished_nano,start_request,detail";

    private final JdbcTemplate jdbc;

    private final JdbcValueCodec codec;

    JdbcExecutionRepository(JdbcTemplate jdbc, JdbcValueCodec codec) {
        this.jdbc = jdbc;
        this.codec = codec;
    }

    @Nullable JobWorkItem findWork(String id) {
        return firstOrNull(jdbc.query("SELECT " + WORK_COLUMNS + " FROM t_tianshu_work WHERE work_id=?", this::mapWork, identity(id)));
    }

    void insertWork(JobWorkItem value) {
        Integer shard = null;
        if (value.shard() != null) {
            shard = value.shard().index();
        }
        jdbc.update("INSERT INTO t_tianshu_work(work_id,run_id,work_key,shard_index,state,version,current_attempt,unresolved,available_second,available_nano,snapshot) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                identity(value.workItemId()), identity(value.runId()), identity(value.workKey()), shard, value.state().name(), value.version(), nullableIdentity(value.currentAttemptId()),
                value.unresolvedExecution(), value.availableAt().getEpochSecond(), value.availableAt().getNano(), codec.write(value));
    }

    JobWorkItem updateWork(JobWorkItem work, JobWorkItemState state, @Nullable String currentAttemptId, boolean unresolved, Instant availableAt) {
        JobWorkItem result = new JobWorkItem(work.workItemId(), work.runId(), work.workKey(), work.parameters(), state,
                currentAttemptId, unresolved, availableAt, work.version() + 1, work.shard());
        saveWork(result);
        return result;
    }

    private void saveWork(JobWorkItem value) {
        jdbc.update("UPDATE t_tianshu_work SET state=?,version=?,current_attempt=?,unresolved=?,available_second=?,available_nano=? WHERE work_id=?",
                value.state().name(), value.version(), nullableIdentity(value.currentAttemptId()), value.unresolvedExecution(), value.availableAt().getEpochSecond(), value.availableAt().getNano(), identity(value.workItemId()));
    }

    List<JobWorkItem> allWork(String runId) {
        return jdbc.query("SELECT " + WORK_COLUMNS + " FROM t_tianshu_work WHERE run_id=? ORDER BY work_id", this::mapWork, identity(runId));
    }

    List<JobWorkItem> queryWork(String runId, @Nullable String afterWorkItemId, int limit) {
        return List.copyOf(jdbc.query("SELECT " + WORK_COLUMNS + " FROM t_tianshu_work WHERE run_id=? AND work_id>? ORDER BY work_id LIMIT ?",
                this::mapWork, identity(runId), cursor(afterWorkItemId), limit));
    }

    /** 按可领取时间排队，未开始的工作重新入队后仍可立即接手。跨页时同一时刻的分片按工作标识续读。 */
    List<JobWorkItem> queryReadyWork(String application, Instant now, @Nullable JobWorkItem after, int limit) {
        Instant afterTime = after == null ? Instant.MIN : after.availableAt();
        byte[] afterId = after == null ? new byte[0] : identity(after.workItemId());
        return jdbc.query("SELECT w.work_id,w.run_id,w.work_key,w.shard_index,w.snapshot,w.state,w.version,w.current_attempt,"
                + "w.unresolved,w.available_second,w.available_nano FROM t_tianshu_work w "
                + "JOIN t_tianshu_run r ON r.run_id=w.run_id WHERE r.application=? AND r.state='OPEN' AND w.state='READY' "
                + "AND (w.available_second<? OR (w.available_second=? AND w.available_nano<=?)) "
                + "AND (w.available_second,w.available_nano,w.work_id)>(?,?,?) "
                + "ORDER BY w.available_second,w.available_nano,w.work_id LIMIT ?",
                this::mapWork, identity(application), now.getEpochSecond(), now.getEpochSecond(), now.getNano(),
                afterTime.getEpochSecond(), afterTime.getNano(), afterId, limit);
    }

    boolean hasPendingWork(String runId) {
        return jdbc.queryForObject("SELECT EXISTS(SELECT 1 FROM t_tianshu_work WHERE run_id=? "
                + "AND state IN ('READY','CLAIMED','BLOCKED'))", Boolean.class, identity(runId));
    }

    boolean hasActiveAuthorization(String runId) {
        return jdbc.queryForObject("SELECT EXISTS(SELECT 1 FROM t_tianshu_work w "
                + "JOIN t_tianshu_attempt a ON a.work_id=w.work_id WHERE w.run_id=? AND a.state IN ('ACTIVE','GRANTED'))",
                Boolean.class, identity(runId));
    }

    @Nullable ExecutionAttempt findAttempt(String id) {
        return firstOrNull(jdbc.query("SELECT " + ATTEMPT_COLUMNS + " FROM t_tianshu_attempt WHERE attempt_id=?", this::mapAttempt, identity(id)));
    }

    /** 在同一行核对首次授权快照，返回关系列中的当前授权，无需再查一次尝试。 */
    @Nullable ExecutionAttempt findAttemptForReplay(ExecutionAssignment recorded) {
        return firstOrNull(jdbc.query("SELECT " + ATTEMPT_COLUMNS + " FROM t_tianshu_attempt WHERE attempt_id=?", (rs, row) -> {
            ExecutionAttempt frozen = readAttempt(rs);
            recorded.verifyOriginalLease(frozen.leaseExpiresAt());
            return currentAttempt(rs, frozen);
        }, identity(recorded.context().attemptId())));
    }

    void insertAttempt(ExecutionAttempt value) {
        jdbc.update("INSERT INTO t_tianshu_attempt(attempt_id,work_id,attempt_number,worker_id,state,lease_second,lease_nano,deadline_second,deadline_nano,finished_second,finished_nano,start_request,detail,snapshot) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                identity(value.attemptId()), identity(value.workItemId()), value.attemptNumber(), identity(value.workerId(), 512), value.state().name(),
                value.leaseExpiresAt().getEpochSecond(), value.leaseExpiresAt().getNano(), value.deadlineAt().getEpochSecond(), value.deadlineAt().getNano(),
                seconds(value.finishedAt()), nanos(value.finishedAt()), nullableIdentity(value.startRequestId()), codec.writeNullableText(value.detail()), codec.write(value));
    }

    void saveAttempt(ExecutionAttempt value) {
        jdbc.update("UPDATE t_tianshu_attempt SET state=?,lease_second=?,lease_nano=?,finished_second=?,finished_nano=?,start_request=?,detail=? WHERE attempt_id=?",
                value.state().name(), value.leaseExpiresAt().getEpochSecond(), value.leaseExpiresAt().getNano(), seconds(value.finishedAt()), nanos(value.finishedAt()),
                nullableIdentity(value.startRequestId()), codec.writeNullableText(value.detail()), identity(value.attemptId()));
    }

    List<ExecutionAttempt> allAttempts(String workItemId) {
        return jdbc.query("SELECT " + ATTEMPT_COLUMNS + " FROM t_tianshu_attempt WHERE work_id=? ORDER BY attempt_number", this::mapAttempt, identity(workItemId));
    }

    List<ExecutionAttempt> queryAttempts(String workItemId, int afterAttemptNumber, int limit) {
        return List.copyOf(jdbc.query("SELECT " + ATTEMPT_COLUMNS + " FROM t_tianshu_attempt WHERE work_id=? AND attempt_number>? ORDER BY attempt_number LIMIT ?",
                this::mapAttempt, identity(workItemId), afterAttemptNumber, limit));
    }

    int countAttempts(String workItemId) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_attempt WHERE work_id=?", Integer.class, identity(workItemId));
    }

    /** 被拒绝的准备和安全让出仍有历史代次，但不消耗业务重试预算。 */
    int countBudgetedAttempts(String workItemId) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM t_tianshu_attempt WHERE work_id=? AND state NOT IN ('REJECTED','YIELDED')",
                Integer.class, identity(workItemId));
    }

    /** 领取时间仅保存在尝试快照中。归属沿原外键读取，不依赖当前尝试指针或工作、运行的业务快照。 */
    @Nullable AttemptOwner findAttemptOwner(String attemptId) {
        return firstOrNull(jdbc.query("SELECT a.attempt_id,a.work_id,a.worker_id,a.attempt_number,a.snapshot,w.run_id,r.application,r.job_name "
                + "FROM t_tianshu_attempt a JOIN t_tianshu_work w ON w.work_id=a.work_id "
                + "JOIN t_tianshu_run r ON r.run_id=w.run_id WHERE a.attempt_id=?", (rs, row) -> {
            ExecutionAttempt attempt = readAttempt(rs);
            return new AttemptOwner(readJobKey(rs), text(rs.getBytes("run_id")), attempt.workItemId(), attempt.attemptId(), attempt.workerId(), attempt.claimedAt());
        }, identity(attemptId)));
    }

    private JobWorkItem mapWork(ResultSet rs, int row) throws SQLException {
        JobWorkItem frozen = codec.read(rs.getString("snapshot"), JobWorkItem.class);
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
    }

    private ExecutionAttempt mapAttempt(ResultSet rs, int row) throws SQLException {
        return currentAttempt(rs, readAttempt(rs));
    }

    private ExecutionAttempt currentAttempt(ResultSet rs, ExecutionAttempt frozen) throws SQLException {
        return new ExecutionAttempt(frozen.attemptId(), frozen.workItemId(), frozen.attemptNumber(), frozen.workerId(),
                ExecutionAttemptState.valueOf(rs.getString("state")), frozen.claimedAt(),
                Instant.ofEpochSecond(rs.getLong("lease_second"), rs.getInt("lease_nano")),
                Instant.ofEpochSecond(rs.getLong("deadline_second"), rs.getInt("deadline_nano")), time(rs, "finished"),
                codec.readNullableText(rs.getString("detail")), nullableText(rs.getBytes("start_request")));
    }

    /** 锁定任务、推进授权和查询历史均须先确认快照属于所读的尝试，不能沿错配身份更新另一片。 */
    private ExecutionAttempt readAttempt(ResultSet rs) throws SQLException {
        try {
            ExecutionAttempt attempt = codec.read(rs.getString("snapshot"), ExecutionAttempt.class);
            if (attempt == null || attempt.claimedAt() == null || attempt.leaseExpiresAt() == null) {
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "缺少执行尝试或原租约时间");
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
}
