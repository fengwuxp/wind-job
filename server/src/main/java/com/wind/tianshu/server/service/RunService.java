package com.wind.tianshu.server.service;

import com.wind.tianshu.server.domain.Attempt;
import com.wind.tianshu.server.domain.JobKey;
import com.wind.tianshu.server.domain.Run;
import com.wind.tianshu.server.domain.Shard;
import com.wind.tianshu.server.domain.enums.ShardState;
import com.wind.tianshu.server.domain.enums.TriggerType;
import com.wind.tianshu.server.store.ShardRepository;
import com.wind.tianshu.server.store.Store;
import org.jspecify.annotations.NullMarked;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * 运行管理：取消、重跑与查询。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public final class RunService {

    private static final int MAX_LIST_LIMIT = 200;

    private final Store store;

    private final RunOperations operations;

    private final Clock clock;

    public RunService(Store store, Clock clock) {
        this.store = store;
        this.operations = new RunOperations(store);
        this.clock = clock;
    }

    /**
     * 请求取消：待领取的分片立即取消，运行中的分片通过心跳通知 Worker 协作退出。已结束的运行保持不变。
     *
     * @param runId 运行标识
     * @return 取消后的运行
     */
    public Run cancel(String runId) {
        return Objects.requireNonNull(store.tx().execute(status -> {
            Run run = store.runs().findForUpdate(runId)
                    .orElseThrow(() -> JobOperationException.notFound("运行不存在：" + runId));
            Run cancelling = run.requestCancel();
            if (cancelling == run) {
                return run;
            }
            store.runs().update(cancelling);
            List<ShardRepository.Change> changes = store.shards().listByRun(runId).stream()
                    .filter(shard -> shard.state() == ShardState.PENDING)
                    .map(shard -> new ShardRepository.Change(shard, shard.cancelPending()))
                    .toList();
            store.shards().updateAll(changes);
            return operations.refreshRunState(cancelling, clock.instant());
        }));
    }

    /**
     * 基于已结束运行的配置快照与分片参数创建新运行。同一请求号重复提交返回同一个运行。
     *
     * @param runId     来源运行
     * @param scope     重跑范围
     * @param requestId 调用方请求号，重试时保持不变
     * @return 新运行
     */
    public Run rerun(String runId, RerunScope scope, String requestId) {
        String triggerKey = Run.rerunTriggerKey(requestId);
        return Objects.requireNonNull(store.tx().execute(status -> {
            Run source = store.runs().find(runId)
                    .orElseThrow(() -> JobOperationException.notFound("运行不存在：" + runId));
            if (!source.state().isTerminal()) {
                throw JobOperationException.conflict("运行尚未结束，不能重跑：" + runId);
            }
            List<Integer> indexes = store.shards().listByRun(runId).stream()
                    .filter(shard -> scope == RerunScope.ALL || shard.state() == ShardState.FAILED)
                    .map(Shard::shardIndex)
                    .toList();
            if (indexes.isEmpty()) {
                throw JobOperationException.conflict("运行没有失败的分片：" + runId);
            }
            Instant now = clock.instant();
            return operations.launch(source.jobKey(), source.config(), TriggerType.RERUN, triggerKey, now, indexes,
                    runId, now);
        }));
    }

    public Run find(String runId) {
        return store.runs().find(runId).orElseThrow(() -> JobOperationException.notFound("运行不存在：" + runId));
    }

    /**
     * @param key   任务身份
     * @param limit 最多返回条数，上限 200
     * @return 最近的运行，新的在前
     */
    public List<Run> listByJob(JobKey key, int limit) {
        return store.runs().listByJob(key, Math.clamp(limit, 1, MAX_LIST_LIMIT));
    }

    public List<Shard> shards(String runId) {
        return store.shards().listByRun(runId);
    }

    public List<Attempt> attempts(String runId, int shardIndex) {
        return store.attempts().listByShard(runId, shardIndex);
    }

    /**
     * 重跑范围。
     */
    public enum RerunScope {

        /**
         * 来源运行的全部分片。
         */
        ALL,

        /**
         * 来源运行中失败的分片。
         */
        FAILED
    }
}
