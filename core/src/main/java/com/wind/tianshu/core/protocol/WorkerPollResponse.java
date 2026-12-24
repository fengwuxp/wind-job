package com.wind.tianshu.core.protocol;

import org.jspecify.annotations.NullMarked;

import java.util.List;

/**
 * 本轮长轮询成功派发给当前节点的分片执行任务列表（等待超时仍无可领取分片时返回空列表）。
 *
 * @param tasks 本轮派发的分片执行任务列表
 */
@NullMarked
public record WorkerPollResponse(List<ShardExecutionTask> tasks) {

    public WorkerPollResponse {
        tasks = List.copyOf(tasks);
    }
}
