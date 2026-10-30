package com.wind.tianshu.spi.model;

import com.wind.tianshu.model.JobContext;
import com.wind.tianshu.model.HandlerCapability;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.Objects;

/**
 * 分片执行授权和运行快照。storeTime 是本次存储原子操作中校验授权所使用的时间，重放会重新采样。
 *
 * @param context 分片执行事实
 * @param handlerKey 处理器标识
 * @param parameters 运行参数快照
 * @param leaseExpiresAt 原授权到期时间
 * @param deadlineAt 尝试固定截止时间
 * @param storeTime 本次存储侧校验时间，不可由客户端或 Server 本地时钟补造
 * @param handlerCapability 本次领取时已校验的本地绑定；null 表示无版本的旧协议
 */
@NullMarked
public record ShardExecutionAssignment(JobContext context, String handlerKey, String parameters, Instant leaseExpiresAt, Instant deadlineAt,
                                       Instant storeTime, @Nullable HandlerCapability handlerCapability) {

    public ShardExecutionAssignment(JobContext context, String handlerKey, String parameters, Instant leaseExpiresAt, Instant deadlineAt,
                                    Instant storeTime) {
        this(context, handlerKey, parameters, leaseExpiresAt, deadlineAt, storeTime, null);
    }

    public ShardExecutionAssignment {
        Objects.requireNonNull(storeTime, "存储时间样本不能为空");
        if (!leaseExpiresAt.isAfter(storeTime) || !deadlineAt.isAfter(storeTime)) {
            throw new IllegalArgumentException("存储时间样本时授权必须有效");
        }
    }
}
