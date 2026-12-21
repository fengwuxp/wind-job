package com.wind.tianshu.server.logging;

import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.spi.AttemptOwnerLookup;
import com.wind.tianshu.spi.ShardedJobStore;
import com.wind.tianshu.spi.model.AttemptOwner;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * 兼容仅暴露 ShardedJobStore 的存储和代理。沿不可变归属逐级核对，避免错属对象写入归档头。
 * 已有接入方均能直接提供归属查询后可移除。
 *
 * @author wuxp
 * @since 2026-12-21
 */
@NullMarked
final class StoreAttemptOwnerLookup implements AttemptOwnerLookup {

    private final ShardedJobStore store;

    StoreAttemptOwnerLookup(ShardedJobStore store) {
        this.store = store;
    }

    @Override
    public @Nullable AttemptOwner findAttemptOwner(String attemptId) {
        ExecutionAttempt attempt = store.findAttempt(attemptId);
        if (attempt == null) {
            return null;
        }
        checkIdentity(attemptId, attempt.attemptId());
        JobWorkItem work = store.findWorkItem(attempt.workItemId());
        if (work == null) {
            return null;
        }
        checkIdentity(attempt.workItemId(), work.workItemId());
        JobRun run = store.findRun(work.runId());
        if (run == null) {
            return null;
        }
        checkIdentity(work.runId(), run.runId());
        return new AttemptOwner(run.jobKey(), run.runId(), work.workItemId(), attemptId, attempt.workerId(), attempt.claimedAt());
    }

    private static void checkIdentity(String expected, String actual) {
        if (!expected.equals(actual)) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "执行归属与查询标识不一致");
        }
    }
}
