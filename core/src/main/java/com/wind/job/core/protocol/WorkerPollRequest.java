package com.wind.job.core.protocol;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * 已注册进程在绑定命名空间与应用内按空闲容量领取分片，服务端按登记的处理器集合与目标节点筛选。
 *
 * @param namespace  所属逻辑环境命名空间（缺省为 {@code default}）
 * @param appCode    所属应用编码
 * @param workerId   进程唯一标识
 * @param maxShards  本轮最多可接收的分片数，至少为 1
 * @param waitMillis 最长等待毫秒数，0 表示立即返回，服务端可缩短
 */
@NullMarked
public record WorkerPollRequest(String namespace, String appCode, String workerId, int maxShards, long waitMillis) {

    public WorkerPollRequest(@Nullable String namespace, String appCode, String workerId, int maxShards, long waitMillis) {
        String normalizedNs = ProtocolPreconditions.normalizeNamespace(namespace);
        ProtocolPreconditions.requireWorkerIdentity(appCode, workerId);
        if (maxShards < 1 || waitMillis < 0) {
            throw new IllegalArgumentException("领取数量必须为正，等待时间不能为负");
        }
        this.namespace = normalizedNs;
        this.appCode = appCode;
        this.workerId = workerId;
        this.maxShards = maxShards;
        this.waitMillis = waitMillis;
    }

    public WorkerPollRequest(String appCode, String workerId, int maxShards, long waitMillis) {
        this(ProtocolPreconditions.DEFAULT_NAMESPACE, appCode, workerId, maxShards, waitMillis);
    }
}
