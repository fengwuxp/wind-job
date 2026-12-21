package com.wind.tianshu.spi;

import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * 开放运行的恢复与收尾。候选读取不授予写权限，每次回收、停止或关闭都要原子复核。
 * 使用调度存储自身的权威时间。存储不可用必须向调用方报告，不能当作无候选。
 *
 * @author wuxp
 * @since 2026-12-21
 */
@NullMarked
public interface JobRunRecovery {

    /**
     * 按运行标识升序分页读取开放运行，包含仍在正常等待的运行。
     *
     * @param afterRunId 排他游标，首屏为 null
     * @param limit 正数页大小
     * @return 本页候选，读完返回空列表
     */
    List<JobRun> queryOpenRuns(@Nullable String afterRunId, int limit);

    /**
     * 按同一排他游标分页。能独立定位运行的实现应先读取身份，把单条快照解析留到处理该运行时。
     * 旧实现沿用完整读取，整页取数失败必须向外传播。
     *
     * @param afterRunId 上一页最后的运行标识，首屏为 null
     * @param limit 正数页大小
     * @return 本页候选，包含快照待核对的运行
     */
    default List<Candidate> queryRecoveryCandidates(@Nullable String afterRunId, int limit) {
        return queryOpenRuns(afterRunId, limit).stream()
                .map(run -> new Candidate(run.jobKey(), run.runId(), () -> run)).toList();
    }

    /**
     * 分页检查本轮需要停止或回收的工作，最后尝试汇总关闭。允许下一轮继续处理未完成的工作。
     *
     * @param run 开放运行快照，仅供候选发现
     * @param pageSize 每次读取工作候选的数量上限
     * @param stopping 调用方的停止信号，在存储操作之间检查，不在事务内调用
     */
    void reconcileRun(JobRun run, int pageSize, BooleanSupplier stopping);

    /**
     * 对已确认回报所属的运行尝试收尾。与回报分别提交，失败时可由扫描或原回报重放补齐。
     *
     * @param attemptId 已确认回报的执行尝试标识
     */
    void closeReportedRun(String attemptId);

    /**
     * 已定位的恢复候选。分页与诊断使用持久身份，单条快照损坏不能改变游标或指向其他任务。
     *
     * @param jobKey 持久任务身份
     * @param runId 持久运行标识
     * @param snapshot 解析本页已读取的快照，不持有连接、事务或游标
     * @author wuxp
     * @since 2026-12-21
     */
    record Candidate(JobKey jobKey, String runId, Supplier<JobRun> snapshot) {

        /** 解析并核对所属运行。身份不符时报告 STATE_CONFLICT，不授予后续写入权限。 */
        public JobRun load() {
            JobRun run = snapshot.get();
            if (!runId.equals(run.runId()) || !jobKey.equals(run.jobKey())) {
                throw new SchedulerException(SchedulerError.STATE_CONFLICT, "运行快照与持久归属不一致");
            }
            return run;
        }
    }
}
