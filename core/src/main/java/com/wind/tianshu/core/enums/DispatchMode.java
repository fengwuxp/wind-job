package com.wind.tianshu.core.enums;

/**
 * 作业分发执行拓扑模式。
 */
public enum DispatchMode {

    /**
     * 单机均衡执行：单次触发生成 1 个分片（0/1），由任一在线 Worker 领取。
     */
    STANDALONE,

    /**
     * 静态分片执行：单次触发生成 M 个逻辑分片（0..M-1），在在线 Worker 间均衡分配并支持故障转移。
     */
    SHARDING,

    /**
     * 集群广播执行：单次触发按当时在线 Worker 快照生成 N 个定向任务，每台在线 Worker 各执行 1 次，不跨节点故障转移。
     */
    BROADCAST
}
