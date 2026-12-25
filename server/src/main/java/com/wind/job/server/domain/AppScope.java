package com.wind.job.server.domain;

import com.wind.job.core.protocol.ProtocolPreconditions;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * 命名空间与应用组成的二级部署隔离坐标（用于长轮询唤醒桶、广播采样与治理查询定界）。
 *
 * @param namespace 命名空间标识
 * @param appCode   应用编码
 */
@NullMarked
public record AppScope(String namespace, String appCode) {

    public AppScope {
        ProtocolPreconditions.requireNamespace(namespace);
        JobKey.validate(appCode, "appCode");
    }

    /**
     * 归一化可空命名空间并构造应用隔离坐标。
     *
     * @param namespace 可空命名空间，为空时回退至 {@code default}
     * @param appCode   应用编码
     * @return 应用隔离坐标
     */
    public static AppScope of(@Nullable String namespace, String appCode) {
        return new AppScope(ProtocolPreconditions.normalizeNamespace(namespace), appCode);
    }
}
