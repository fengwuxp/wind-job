package com.wind.tianshu.core.protocol;

import org.jspecify.annotations.NullMarked;

/**
 * 已注册进程按空闲容量领取分片，服务端按登记的处理器集合与目标节点筛选。
 *
 * @param appCode 所属应用编码
 * @param workerId 进程唯一标识
 * @param maxShards 本轮最多可接收的分片数，至少为 1
 * @param waitMillis 最长等待毫秒数，0 表示立即返回，服务端可缩短
 */
@NullMarked
public record WorkerPollRequest(String appCode, String workerId, int maxShards, long waitMillis) {

    public WorkerPollRequest {
        ProtocolPreconditions.requireWorkerIdentity(appCode, workerId);
        if (maxShards < 1 || waitMillis < 0) {
            throw new IllegalArgumentException("领取数量必须为正，等待时间不能为负");
        }
    }
}
