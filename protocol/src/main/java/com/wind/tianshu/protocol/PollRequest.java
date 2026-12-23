package com.wind.tianshu.protocol;

import org.jspecify.annotations.NullMarked;

import java.util.Objects;
import java.util.Set;

/**
 * 长轮询领取请求。
 *
 * @param app        应用名称，任务按应用隔离
 * @param workerId   Worker 进程标识，进程内唯一且重启后变化
 * @param handlers   本进程可执行的处理器名称
 * @param maxShards  本次最多领取的分片数，即当前空闲执行槽位
 * @param waitMillis 没有可领取分片时最多等待的毫秒数；Server 会限制上限
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record PollRequest(String app, String workerId, Set<String> handlers, int maxShards, long waitMillis) {

    public PollRequest {
        Objects.requireNonNull(app, "app");
        Objects.requireNonNull(workerId, "workerId");
        handlers = Set.copyOf(handlers);
        if (maxShards < 1) {
            throw new IllegalArgumentException("maxShards 必须大于 0");
        }
        if (waitMillis < 0) {
            throw new IllegalArgumentException("waitMillis 不能为负数");
        }
    }
}
