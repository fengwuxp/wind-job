package com.wind.tianshu.server.view;

import com.wind.tianshu.core.enums.ShardStatus;
import com.wind.tianshu.server.domain.ShardTask;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;

/**
 * 管理端与控制台查询的单次运行分片状态只读视图（隐藏内部心跳送达确认标记等持久化细节）。
 *
 * @param runId          所属运行唯一标识
 * @param shardIndex     原始拓扑的零基分片序号
 * @param shardTotal     原始分片总数（局部重跑保持不变）
 * @param shardParameter 分片绑定的业务映射参数，未配置时为空
 * @param targetWorkerId 广播模式锁定的目标节点标识，非广播为空
 * @param status         分片当前状态
 * @param attemptEpoch   最近一次领取代次（未领取为 0）
 * @param failureCount   已消耗的业务失败重试次数
 * @param failoverCount  已消耗的失联故障转移次数
 * @param availableAt    最早允许领取的时刻
 * @param leaseOwner     当前持有租约的节点标识，非运行中为空
 * @param leaseExpireAt  当前租约到期时刻，非运行中为空
 */
@NullMarked
public record ShardView(String runId, int shardIndex, int shardTotal, @Nullable String shardParameter,
                        @Nullable String targetWorkerId, ShardStatus status, long attemptEpoch, int failureCount,
                        int failoverCount, Instant availableAt, @Nullable String leaseOwner,
                        @Nullable Instant leaseExpireAt) {

    /**
     * 从分片领域实体投影为管理只读视图。
     *
     * @param task 分片领域实体
     * @return 只读分片视图
     */
    public static ShardView from(ShardTask task) {
        return new ShardView(task.runId(), task.shard().index(), task.shard().total(), task.shard().parameter(),
                task.targetWorkerId(), task.status(), task.attemptEpoch(), task.failureCount(), task.failoverCount(),
                task.availableAt(), task.leaseOwner(), task.leaseExpireAt());
    }
}
