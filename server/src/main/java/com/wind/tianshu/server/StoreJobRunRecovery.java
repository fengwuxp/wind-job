package com.wind.tianshu.server;

import com.wind.tianshu.WindJobQueries;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.spi.JobExecutionStore;
import com.wind.tianshu.spi.JobRunRecovery;
import com.wind.tianshu.spi.ShardedJobStore;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.function.BooleanSupplier;

/**
 * 通过正式存储的基础操作恢复运行。只允许沿已核对的工作、尝试和运行归属推进，期限由存储裁决。
 *
 * @author wuxp
 * @since 2026-12-21
 */
@NullMarked
final class StoreJobRunRecovery implements JobRunRecovery {

    private final JobExecutionStore executions;

    private final WindJobQueries queries;

    StoreJobRunRecovery(ShardedJobStore store) {
        this.executions = store;
        this.queries = store;
    }

    @Override
    public List<JobRun> queryOpenRuns(@Nullable String afterRunId, int limit) {
        return executions.queryOpenRuns(afterRunId, limit);
    }

    @Override
    public void reconcileRun(JobRun run, int pageSize, BooleanSupplier stopping) {
        String afterWorkItemId = null;
        while (!stopping.getAsBoolean()) {
            List<JobWorkItem> works = queries.queryWorkItems(run.runId(), afterWorkItemId, pageSize);
            if (works.isEmpty()) {
                break;
            }
            for (JobWorkItem work : works) {
                if (stopping.getAsBoolean()) {
                    return;
                }
                requireIdentity(run.runId(), work.runId());
                if (work.state() == JobWorkItemState.CLAIMED && work.currentAttemptId() != null) {
                    ExecutionAttempt attempt = executions.findAttempt(work.currentAttemptId());
                    if (stopping.getAsBoolean()) {
                        return;
                    }
                    if (attempt == null) {
                        throw new SchedulerException(SchedulerError.NOT_FOUND, "当前执行尝试不存在");
                    }
                    requireIdentity(work.currentAttemptId(), attempt.attemptId());
                    requireIdentity(work.workItemId(), attempt.workItemId());
                    executions.expireAttempt(attempt.attemptId(), attempt.workerId());
                } else if (work.state() == JobWorkItemState.READY) {
                    executions.stopWorkItem(work.workItemId());
                }
            }
            afterWorkItemId = works.getLast().workItemId();
        }
        if (stopping.getAsBoolean()) {
            return;
        }
        JobRun current = queries.findRun(run.runId());
        if (!stopping.getAsBoolean() && current != null) {
            requireIdentity(run.runId(), current.runId());
            executions.closeRun(current.runId(), current.version());
        }
    }

    @Override
    public void closeReportedRun(String attemptId) {
        ExecutionAttempt attempt = executions.findAttempt(attemptId);
        if (attempt == null) {
            throw new SchedulerException(SchedulerError.NOT_FOUND, "执行尝试不存在");
        }
        requireIdentity(attemptId, attempt.attemptId());
        JobWorkItem work = queries.findWorkItem(attempt.workItemId());
        if (work == null) {
            throw new SchedulerException(SchedulerError.NOT_FOUND, "执行工作不存在");
        }
        requireIdentity(attempt.workItemId(), work.workItemId());
        JobRun run = queries.findRun(work.runId());
        if (run == null) {
            throw new SchedulerException(SchedulerError.NOT_FOUND, "运行不存在");
        }
        requireIdentity(work.runId(), run.runId());
        executions.closeRun(run.runId(), run.version());
    }

    private static void requireIdentity(String expected, String actual) {
        if (!expected.equals(actual)) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "恢复查询返回的执行归属与请求不一致");
        }
    }
}
