package com.wind.tianshu.spi;

import com.wind.tianshu.model.JobRun;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.function.BooleanSupplier;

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
}
