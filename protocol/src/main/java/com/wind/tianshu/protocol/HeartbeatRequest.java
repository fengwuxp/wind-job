package com.wind.tianshu.protocol;

import org.jspecify.annotations.NullMarked;

import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Worker 心跳。每个周期一次，与运行中的分片数无关；Server 据此续租、收回未送达的分片并下发取消。
 *
 * @param app      应用名称
 * @param workerId Worker 进程标识
 * @param handlers 本进程可执行的处理器名称
 * @param capacity 最大并发执行数
 * @param running  本进程正在执行的分片，必须包含所有已收到但尚未回报的分片
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record HeartbeatRequest(String app, String workerId, Set<String> handlers, int capacity, List<ShardRef> running) {

    public HeartbeatRequest {
        Objects.requireNonNull(app, "app");
        Objects.requireNonNull(workerId, "workerId");
        handlers = Set.copyOf(handlers);
        running = List.copyOf(running);
        if (capacity < 1) {
            throw new IllegalArgumentException("capacity 必须大于 0");
        }
    }
}
