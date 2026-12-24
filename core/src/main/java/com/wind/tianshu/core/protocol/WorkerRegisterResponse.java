package com.wind.tianshu.core.protocol;

import org.jspecify.annotations.NullMarked;

/**
 * 服务端接纳注册后下发的续租时间约束。Worker 以此确定心跳频率和失联边界。
 *
 * @param heartbeatIntervalMillis 心跳间隔，单位毫秒
 * @param leaseMillis 租约有效期，单位毫秒，至少为心跳间隔的三倍
 */
@NullMarked
public record WorkerRegisterResponse(long heartbeatIntervalMillis, long leaseMillis) {

    public WorkerRegisterResponse {
        if (heartbeatIntervalMillis < 1 || heartbeatIntervalMillis > leaseMillis / 3) {
            throw new IllegalArgumentException("租约至少覆盖三个心跳间隔");
        }
    }
}
