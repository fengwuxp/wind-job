package com.wind.tianshu.jdbc;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.support.ExecutionTransitions;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.List;

import static com.wind.tianshu.jdbc.JdbcStoreDatabase.required;
import static com.wind.tianshu.jdbc.JdbcValueCodec.identity;
import static com.wind.tianshu.jdbc.JdbcValueCodec.text;

/**
 * JDBC 恢复候选与运行收尾。只读预选可以跳过无效写入，真正关闭时须在任务锁内重新汇总。
 * 每次调用使用所属 Store 的事务和时间，候选页之间不持锁。
 *
 * @author wuxp
 * @since 2026-12-21
 */
@NullMarked
final class JdbcRunRecovery {

    private final JdbcStoreDatabase database;

    private final JdbcRunRepository runs;

    private final JdbcExecutionRepository executions;

    JdbcRunRecovery(JdbcStoreDatabase database, JdbcRunRepository runs, JdbcExecutionRepository executions) {
        this.database = database;
        this.runs = runs;
        this.executions = executions;
    }

    List<RecoveryCandidate> candidates(JobRun run, byte[] after, int limit) {
        return database.atomic(() -> recoveryCandidates(run, after, limit, database.now()));
    }

    void tryClose(String runId, long version) {
        database.atomic(() -> {
            if (executions.hasPendingWork(runId)) {
                return false;
            }
            return closeRun(runId, version);
        });
    }

    void closeReportedRun(String attemptId) {
        database.atomic(() -> {
            JobRun owner = required(runs.findReportedRun(attemptId));
            if (owner.state() != JobRunState.OPEN || executions.hasPendingWork(owner.runId())) {
                return false;
            }
            database.lockJob(owner.jobKey());
            return closeLockedRun(owner.runId(), owner.version());
        });
    }

    boolean closeRun(String runId, long expectedVersion) {
        return database.atomic(() -> {
            if (database.shared()) {
                database.lockJob(required(runs.find(runId)).jobKey());
            }
            return closeLockedRun(runId, expectedVersion);
        });
    }

    private boolean closeLockedRun(String runId, long expectedVersion) {
        JobRun run = required(runs.find(runId));
        if (run.state() != JobRunState.OPEN) {
            return true;
        }
        if (run.version() != expectedVersion || executions.hasPendingWork(runId)) {
            return false;
        }
        // 授权可能尚未回收，不能仅依据工作指针或租约时刻判断。
        if (executions.hasActiveAuthorization(runId)) {
            return false;
        }
        List<JobWorkItemState> states = executions.allWork(runId).stream().map(JobWorkItem::state).toList();
        JobRunState result = JobRunState.aggregate(states, true);
        if (result == JobRunState.OPEN) {
            return false;
        }
        runs.save(run, result, run.cancelRequestedAt());
        return true;
    }

    /** 关联同时匹配工作和尝试。保留错误指针用于诊断，避免把坏记录过滤成正常等待。 */
    private List<RecoveryCandidate> recoveryCandidates(JobRun run, byte[] after, int limit, Instant now) {
        boolean stopped = ExecutionTransitions.isStopped(run, now);
        return database.jdbc().query("SELECT w.work_id,w.state,w.current_attempt,a.worker_id,a.state AS attempt_state "
                + "FROM t_tianshu_work w LEFT JOIN t_tianshu_attempt a ON a.attempt_id=w.current_attempt AND a.work_id=w.work_id "
                + "WHERE w.run_id=? AND w.work_id>? AND ((w.state='READY' AND ?) OR "
                + "(w.state='CLAIMED' AND (a.attempt_id IS NULL OR a.state NOT IN ('GRANTED','ACTIVE') "
                + "OR (a.lease_second,a.lease_nano)<=(?,?) OR (a.deadline_second,a.deadline_nano)<=(?,?)))) "
                + "ORDER BY w.work_id LIMIT ?", (rs, row) -> {
            String workId = text(rs.getBytes("work_id"));
            if (JobWorkItemState.READY.name().equals(rs.getString("state"))) {
                return new RecoveryCandidate(workId, null, null);
            }
            String state = rs.getString("attempt_state");
            if (state == null) {
                throw new SchedulerException(SchedulerError.NOT_FOUND, "当前执行尝试不存在或不属于该工作");
            }
            if (!ExecutionAttemptState.GRANTED.name().equals(state) && !ExecutionAttemptState.ACTIVE.name().equals(state)) {
                throw new SchedulerException(SchedulerError.STATE_CONFLICT, "当前执行尝试没有活动授权");
            }
            return new RecoveryCandidate(workId, text(rs.getBytes("current_attempt")), text(rs.getBytes("worker_id")));
        }, identity(run.runId()), after, stopped, now.getEpochSecond(), now.getNano(), now.getEpochSecond(), now.getNano(), limit);
    }

    record RecoveryCandidate(String workId, @Nullable String attemptId, @Nullable String workerId) {
    }
}
