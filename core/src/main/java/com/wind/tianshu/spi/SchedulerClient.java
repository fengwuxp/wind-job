package com.wind.tianshu.spi;

import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ExecutionAssignment;
import org.jspecify.annotations.NullMarked;

import java.util.List;

/**
 * 兼容旧任意工作领取的 Java 协议。正式 Worker 和 HTTP v2 使用 {@link WorkerOperations}。
 * 旧领取仍保留原工作身份和回执语义，待已有接入方迁移后再评估移除。
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public interface SchedulerClient extends WorkerOperations {

    /**
     * 供旧 Java 调用方领取任意工作。HTTP v2 不支持此入口，返回 STATE_CONFLICT，固定分片使用 {@link #claimShards}。
     * 已经授予工作的相同请求返回原批授权，包括原到期点；过期不能隐式换一批工作。
     * 非空批次的请求内容冲突应拒绝；重放时须检查全部授权仍有效且仍属于原工作，以及同任务其他运行的未知执行风险，
     * 授权失效则整个批次报告 EXECUTION_EXPIRED，其他运行存在未知执行风险时报告 STATE_CONFLICT；
     * 均不返回缩减批次或新授权。
     * 空领取不产生授权或回执，相同请求再次调用允许发现新工作。
     *
     * @param request 能力、容量和请求身份
     * @return 不可变授权列表；空列表表示当前无可领取工作，通信错误必须抛错
     */
    List<ExecutionAssignment> claim(ClaimWorkRequest request);
}
