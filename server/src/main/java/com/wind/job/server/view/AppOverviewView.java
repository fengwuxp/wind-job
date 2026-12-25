package com.wind.job.server.view;

import org.jspecify.annotations.NullMarked;

/**
 * 指定命名空间与应用作用域内的四象运行态势总览视图。
 *
 * @param namespace     命名空间标识
 * @param appCode       应用编码
 * @param totalJobs     当前任务定义总数
 * @param enabledJobs   已启用自动调度的任务数
 * @param runningRuns   当前在途运行（{@code RUNNING}）批次数量
 * @param failedRuns    当前留存期内的失败运行（{@code FAILED}）批次数量
 * @param onlineWorkers 在线节点数量
 * @param totalCapacity 在线节点声明的总并发分片容量
 */
@NullMarked
public record AppOverviewView(String namespace, String appCode, long totalJobs, long enabledJobs,
                              long runningRuns, long failedRuns, int onlineWorkers, int totalCapacity) {
}
