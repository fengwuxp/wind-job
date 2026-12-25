package com.wind.job.server.view;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;

/**
 * 命名空间级应用管理视图，融合应用业务元数据与四象实时运行态势。
 *
 * @param namespace     所属命名空间
 * @param appCode       应用唯一编码
 * @param appName       应用展示名称（未显式编辑时等于 {@code appCode}）
 * @param owner         应用负责人或团队，可空
 * @param description   应用职责说明，可空
 * @param totalJobs     当前任务定义总数
 * @param enabledJobs   已启用自动调度的任务数
 * @param runningRuns   当前在途运行（{@code RUNNING}）批次数量
 * @param failedRuns    留存期内的失败运行（{@code FAILED}）批次数量
 * @param onlineWorkers 当前在线 Worker 节点数量
 * @param totalCapacity 当前在线节点声明的总并发分片容量
 * @param updatedAt     最近应用元数据维护时刻，仅由历史任务或节点隐式推导且尚未落库时可空
 */
@NullMarked
public record AppSummaryView(String namespace, String appCode, String appName, @Nullable String owner,
                             @Nullable String description, long totalJobs, long enabledJobs,
                             long runningRuns, long failedRuns, int onlineWorkers, int totalCapacity,
                             @Nullable Instant updatedAt) {
}
