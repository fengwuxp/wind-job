package com.wind.tianshu.model;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;

/**
 * 一次执行授权或执行准备拒绝的不可变历史视图；迟到证据不改写旧终态。
 *
 * @param attemptId 本次尝试标识
 * @param workItemId 所属稳定工作
 * @param attemptNumber 从 1 开始的执行代次，工作重试时递增，不重置
 * @param workerId 本次 Worker 进程身份，进程重启时重新生成
 * @param state 执行授权及结果的观测状态
 * @param claimedAt 授权或准备拒绝提交时间，不冒充业务开始时间
 * @param leaseExpiresAt 存储侧裁决的授权到期时间
 * @param deadlineAt 本次尝试的固定截止时间，续租不能延长
 * @param finishedAt 尝试结束时间；ACTIVE 时为 null
 * @param detail 必要的脱敏结果说明或停止原因
 * @param startRequestId 新协议已发开始许可的请求身份；null 不推断旧 ACTIVE 是否开始
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record ExecutionAttempt(String attemptId, String workItemId, int attemptNumber, String workerId, ExecutionAttemptState state, Instant claimedAt, Instant leaseExpiresAt, Instant deadlineAt, @Nullable Instant finishedAt, @Nullable String detail, @Nullable String startRequestId) {

    public ExecutionAttempt(String attemptId, String workItemId, int attemptNumber, String workerId, ExecutionAttemptState state, Instant claimedAt, Instant leaseExpiresAt, Instant deadlineAt, @Nullable Instant finishedAt, @Nullable String detail) {
        this(attemptId, workItemId, attemptNumber, workerId, state, claimedAt, leaseExpiresAt, deadlineAt, finishedAt, detail, null);
    }

    /** 仍有待完成或回收的授权。即使租约过期，回收提交前授权记录仍然存在。 */
    public boolean hasAuthorization() {
        return state == ExecutionAttemptState.ACTIVE || state == ExecutionAttemptState.GRANTED;
    }

    /** 当前授权须双向匹配工作与尝试，且属于指定 Worker。时间条件单独裁决。 */
    public boolean isCurrentGrantFor(String worker, JobWorkItem work) {
        return hasAuthorization() && workerId.equals(worker) && work.state() == JobWorkItemState.CLAIMED
                && workItemId.equals(work.workItemId()) && attemptId.equals(work.currentAttemptId());
    }

    /** 以同一存储时间核对租约与固定期限，到达任一边界即失效。 */
    public boolean withinLease(Instant now) {
        return leaseExpiresAt.isAfter(now) && deadlineAt.isAfter(now);
    }

    /** 在存储原子操作内核对当前授权，身份或时间失效均报告 EXECUTION_EXPIRED。 */
    public void requireValidGrant(String worker, JobWorkItem work, Instant now) {
        if (!isCurrentGrantFor(worker, work)) {
            throw new SchedulerException(SchedulerError.EXECUTION_EXPIRED, "执行身份已失效");
        }
        if (!withinLease(now)) {
            throw new SchedulerException(SchedulerError.EXECUTION_EXPIRED, "执行授权已过期");
        }
    }
}
