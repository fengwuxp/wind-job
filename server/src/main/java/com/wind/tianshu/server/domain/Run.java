package com.wind.tianshu.server.domain;

import com.wind.tianshu.server.domain.enums.RunState;
import com.wind.tianshu.server.domain.enums.ShardState;
import com.wind.tianshu.server.domain.enums.TriggerType;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.stream.IntStream;

/**
 * 一次运行：任务的一次触发，创建时冻结任务配置。
 * <p>
 * {@code triggerKey} 在同一任务内唯一，用于触发去重：计划触发为 {@code S:<计划时刻毫秒>}，
 * 手动触发为 {@code M:<请求号>}，重跑为 {@code R:<请求号>}。
 *
 * @param runId           运行标识
 * @param jobKey          所属任务
 * @param trigger         触发来源
 * @param triggerKey      触发去重键
 * @param scheduledTime   计划触发时刻；手动触发与重跑为受理时刻
 * @param config          任务配置快照
 * @param state           运行状态
 * @param cancelRequested 是否已请求取消
 * @param rerunOf         重跑来源的运行标识
 * @param createdAt       创建时刻
 * @param finishedAt      结束时刻
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record Run(String runId, JobKey jobKey, TriggerType trigger, String triggerKey, Instant scheduledTime,
                  JobConfig config, RunState state, boolean cancelRequested, @Nullable String rerunOf, Instant createdAt,
                  @Nullable Instant finishedAt) {

    public Run {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(jobKey, "jobKey");
        Objects.requireNonNull(trigger, "trigger");
        Objects.requireNonNull(triggerKey, "triggerKey");
        Objects.requireNonNull(scheduledTime, "scheduledTime");
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(createdAt, "createdAt");
    }

    /**
     * 计划触发的去重键。
     *
     * @param scheduledTime 计划时刻
     * @return 去重键
     */
    public static String scheduledTriggerKey(Instant scheduledTime) {
        return "S:" + scheduledTime.toEpochMilli();
    }

    /**
     * 手动触发的去重键。
     *
     * @param requestId 调用方请求号，重试时必须保持不变
     * @return 去重键
     */
    public static String manualTriggerKey(String requestId) {
        return "M:" + requireRequestId(requestId);
    }

    /**
     * 重跑的去重键。
     *
     * @param requestId 调用方请求号，重试时必须保持不变
     * @return 去重键
     */
    public static String rerunTriggerKey(String requestId) {
        return "R:" + requireRequestId(requestId);
    }

    /**
     * 创建运行中的运行。
     *
     * @param runId         运行标识
     * @param jobKey        所属任务
     * @param config        配置快照
     * @param trigger       触发来源
     * @param triggerKey    触发去重键
     * @param scheduledTime 计划触发时刻
     * @param rerunOf       重跑来源
     * @param now           当前时刻
     * @return 新运行
     */
    public static Run start(String runId, JobKey jobKey, JobConfig config, TriggerType trigger, String triggerKey,
                            Instant scheduledTime, @Nullable String rerunOf, Instant now) {
        return new Run(runId, jobKey, trigger, triggerKey, scheduledTime, config, RunState.RUNNING, false, rerunOf, now,
                null);
    }

    /**
     * 按配置快照创建指定序号的待领取分片。
     *
     * @param shardIndexes 分片序号，必须在分片总数范围内
     * @param now          当前时刻，分片立即可领取
     * @return 待领取分片
     */
    public List<Shard> newShards(Collection<Integer> shardIndexes, Instant now) {
        if (shardIndexes.isEmpty()) {
            throw new IllegalArgumentException("运行至少包含一个分片");
        }
        return shardIndexes.stream()
                .sorted()
                .map(index -> Shard.pending(this, index, now))
                .toList();
    }

    /**
     * @param now 当前时刻
     * @return 全部分片均待领取的分片列表
     */
    public List<Shard> newShards(Instant now) {
        return newShards(IntStream.range(0, config.shardingTotal()).boxed().toList(), now);
    }

    /**
     * 按分片状态聚合运行状态，进入终态时记录结束时刻。
     *
     * @param shardStates 全部分片状态
     * @param now         当前时刻
     * @return 更新后的运行
     */
    public Run aggregate(Collection<ShardState> shardStates, Instant now) {
        RunState next = RunState.aggregate(shardStates);
        Instant finished = next.isTerminal() ? now : null;
        return new Run(runId, jobKey, trigger, triggerKey, scheduledTime, config, next, cancelRequested, rerunOf,
                createdAt, finished);
    }

    /**
     * 标记取消请求。已结束的运行保持不变。
     *
     * @return 更新后的运行
     */
    public Run requestCancel() {
        if (state.isTerminal() || cancelRequested) {
            return this;
        }
        return new Run(runId, jobKey, trigger, triggerKey, scheduledTime, config, state, true, rerunOf, createdAt,
                finishedAt);
    }

    private static String requireRequestId(String requestId) {
        Objects.requireNonNull(requestId, "requestId");
        if (requestId.isBlank() || requestId.length() > 64) {
            throw new IllegalArgumentException("requestId 不能为空且长度不能超过 64");
        }
        return requestId;
    }
}
