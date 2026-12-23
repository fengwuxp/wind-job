package com.wind.tianshu.protocol;

import org.jspecify.annotations.NullMarked;

import java.util.List;

/**
 * 心跳响应。
 *
 * @param cancel 需要停止的分片执行：运行已取消、执行已超时，或该执行已不再有效
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record HeartbeatResponse(List<ShardRef> cancel) {

    public HeartbeatResponse {
        cancel = List.copyOf(cancel);
    }
}
