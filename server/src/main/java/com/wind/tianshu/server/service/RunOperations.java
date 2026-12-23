package com.wind.tianshu.server.service;

import com.wind.tianshu.server.domain.JobConfig;
import com.wind.tianshu.server.domain.JobKey;
import com.wind.tianshu.server.domain.Run;
import com.wind.tianshu.server.domain.Shard;
import com.wind.tianshu.server.domain.enums.AttemptOutcome;
import com.wind.tianshu.server.domain.enums.ShardState;
import com.wind.tianshu.server.domain.enums.TriggerType;
import com.wind.tianshu.server.store.Store;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import java.util.function.Predicate;

/**
 * 运行与分片的事务内操作，供触发、管理与 Worker 用例共用。所有方法都必须在事务内调用。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
final class RunOperations {

    private final Store store;

    RunOperations(Store store) {
        this.store = store;
    }

    /**
     * 创建运行及其分片；同一任务的触发去重键已存在时直接返回已有运行。
     *
     * @param key           任务身份
     * @param config        配置快照
     * @param trigger       触发来源
     * @param triggerKey    触发去重键
     * @param scheduledTime 计划触发时刻
     * @param shardIndexes  分片序号；为空表示全部分片
     * @param rerunOf       重跑来源
     * @param now           当前时刻
     * @return 新建或已有的运行
     */
    Run launch(JobKey key, JobConfig config, TriggerType trigger, String triggerKey, Instant scheduledTime,
               @Nullable Collection<Integer> shardIndexes, @Nullable String rerunOf, Instant now) {
        Run existing = store.runs().findByTriggerKey(key, triggerKey).orElse(null);
        if (existing != null) {
            return existing;
        }
        String runId = UUID.randomUUID().toString().replace("-", "");
        Run run = Run.start(runId, key, config, trigger, triggerKey, scheduledTime, rerunOf, now);
        List<Shard> shards = shardIndexes == null ? run.newShards(now) : run.newShards(shardIndexes, now);
        store.runs().insert(run);
        store.shards().insertAll(shards);
        return run;
    }

    /**
     * 结束分片的一次执行：锁定运行，确认分片仍满足前提后按规则决定下一个状态，写入尝试结果，必要时聚合运行状态。
     *
     * @param runId        运行标识
     * @param shardIndex   分片序号
     * @param precondition 分片必须满足的前提，例如仍由该执行持有、租约已到期
     * @param outcome      执行结果
     * @param retryable    失败是否允许重试
     * @param error        摘要
     * @param now          当前时刻
     * @return 前提满足并完成结算时为 {@code true}
     */
    boolean settle(String runId, int shardIndex, Predicate<Shard> precondition, AttemptOutcome outcome,
                   boolean retryable, @Nullable String error, Instant now) {
        Run run = store.runs().findForUpdate(runId).orElse(null);
        if (run == null) {
            return false;
        }
        Shard shard = store.shards().find(runId, shardIndex).orElse(null);
        if (shard == null || !precondition.test(shard)) {
            return false;
        }
        Shard next = shard.settle(outcome, retryable, run.cancelRequested(), run.config(), now);
        if (!store.shards().update(shard, next)) {
            return false;
        }
        store.attempts().finish(runId, shardIndex, shard.attemptNo(), outcome, error, now);
        if (next.state().isTerminal()) {
            refreshRunState(run, now);
        }
        return true;
    }

    /**
     * 按分片状态重新聚合运行状态；调用方必须已锁定运行。
     *
     * @param run 已锁定的运行
     * @param now 当前时刻
     * @return 聚合后的运行
     */
    Run refreshRunState(Run run, Instant now) {
        List<ShardState> states = store.shards().listByRun(run.runId()).stream()
                .map(Shard::state)
                .toList();
        Run aggregated = run.aggregate(states, now);
        if (aggregated.state() != run.state()) {
            store.runs().update(aggregated);
        }
        return aggregated;
    }
}
