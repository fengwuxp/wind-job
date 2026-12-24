package com.wind.tianshu.core.protocol;

import org.jspecify.annotations.NullMarked;

import java.util.List;

/**
 * 本轮心跳的逐尝试执行控制指令回执。Worker 按 {@link ShardAttemptId} 精确匹配指令，并使用本地单调时钟计算失联自围栏时长。
 *
 * @param directives 与在途分片尝试显式绑定的执行控制指令列表，顺序无关
 */
@NullMarked
public record WorkerHeartbeatResponse(List<ShardAttemptDirective> directives) {

    public WorkerHeartbeatResponse {
        directives = List.copyOf(directives);
    }
}
