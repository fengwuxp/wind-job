package com.wind.tianshu.server.domain;

import org.jspecify.annotations.NullMarked;

import java.time.Instant;
import java.util.Objects;
import java.util.Set;

/**
 * 最近一次心跳观察到的 Worker 实例。只用于领取均衡与展示，不参与执行授权判断。
 *
 * @param app           应用名称
 * @param workerId      Worker 进程标识
 * @param handlers      声明的处理器
 * @param capacity      最大并发执行数
 * @param lastHeartbeat 最近心跳时刻
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record WorkerInstance(String app, String workerId, Set<String> handlers, int capacity, Instant lastHeartbeat) {

    public WorkerInstance {
        Objects.requireNonNull(app, "app");
        Objects.requireNonNull(workerId, "workerId");
        handlers = Set.copyOf(handlers);
        Objects.requireNonNull(lastHeartbeat, "lastHeartbeat");
    }
}
