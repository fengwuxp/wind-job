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

import static com.wind.tianshu.jdbc.JdbcFacts.identity;
import static com.wind.tianshu.jdbc.JdbcFacts.required;
import static com.wind.tianshu.jdbc.JdbcFacts.text;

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

    private final JdbcFacts facts;

    JdbcRunRecovery(JdbcStoreDatabase database, JdbcFacts facts) {
        this.database = database;
        this.facts = facts;
    }

    List<RecoveryCandidate> candidates(JobRun run, byte[] after, int limit) {
        return database.atomic(() -> recoveryCandidates(run, after, limit, database.now()));
    }

    void tryClose(String runId, long version) {
        database.atomic(() -> {
            if (hasPendingWork(runId)) {
                return false;
            }
            return closeRun(runId, version);
        });
    }

    void closeReportedRun(String attemptId) {
        database.atomic(() -> {
            JobRun owner = required(reportedRun(attemptId));
            if (owner.state() != JobRunState.OPEN || hasPendingWork(owner.runId())) {
                return false;
            }
            database.lockJob(owner.jobKey());
            return closeLockedRun(owner.runId(), owner.version());
        });
    }

    boolean closeRun(String runId, long expectedVersion) {
        return database.atomic(() -> {
            if (database.shared()) {
                database.lockJob(required(facts.run(runId)).jobKey());
            }
            return closeLockedRun(runId, expectedVersion);
        });
    }

    private boolean closeLockedRun(String runId, long expectedVersion) {
        JobRun run = required(facts.run(runId));
        if (run.state() != JobRunState.OPEN) {
            return true;
        }
        if (run.version() != expectedVersion || hasPendingWork(runId)) {
            return false;
        }
        // 授权可能尚未回收，不能仅依据工作指针或租约时刻判断。
        boolean authorized = facts.jdbc.queryForObject("SELECT EXISTS(SELECT 1 FROM t_tianshu_work w "
                + "JOIN t_tianshu_attempt a ON a.work_id=w.work_id WHERE w.run_id=? AND a.state IN ('ACTIVE','GRANTED'))",
                Boolean.class, identity(runId));
        if (authorized) {
            return false;
        }
        List<JobWorkItemState> states = facts.works(runId).stream().map(JobWorkItem::state).toList();
        JobRunState result = JobRunState.aggregate(states, true);
        if (result == JobRunState.OPEN) {
            return false;
        }
        facts.saveRun(run, result, run.cancelRequestedAt());
        return true;
    }

    /** 借助不可变的归属链定位回报所属运行，写入前仍须锁定任务并重读运行状态。 */
    private @Nullable JobRun reportedRun(String attemptId) {
        return facts.one(facts.jdbc.query("SELECT r.run_id,r.application,r.job_name,r.snapshot,r.state,r.version,r.cancel_second,r.cancel_nano FROM t_tianshu_attempt a "
                + "JOIN t_tianshu_work w ON w.work_id=a.work_id JOIN t_tianshu_run r ON r.run_id=w.run_id "
                + "WHERE a.attempt_id=?", facts.runRow, identity(attemptId)));
    }

    private boolean hasPendingWork(String runId) {
        return facts.jdbc.queryForObject("SELECT EXISTS(SELECT 1 FROM t_tianshu_work WHERE run_id=? "
                + "AND state IN ('READY','CLAIMED','BLOCKED'))", Boolean.class, identity(runId));
    }

    /** 关联同时匹配工作和尝试。保留错误指针用于诊断，避免把坏记录过滤成正常等待。 */
    private List<RecoveryCandidate> recoveryCandidates(JobRun run, byte[] after, int limit, Instant now) {
        boolean stopped = ExecutionTransitions.isStopped(run, now);
        return facts.jdbc.query("SELECT w.work_id,w.state,w.current_attempt,a.worker_id,a.state AS attempt_state "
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
