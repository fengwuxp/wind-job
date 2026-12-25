package com.wind.job.server.store;

import com.wind.job.core.WindJobShard;
import com.wind.job.core.definition.WindJobDefinition;
import com.wind.job.core.enums.ShardStatus;
import com.wind.job.core.protocol.ShardAttemptId;
import com.wind.job.server.domain.AppScope;
import com.wind.job.server.domain.JobRun;
import com.wind.job.server.domain.ShardTask;
import com.wind.job.server.domain.WorkerNode;
import com.wind.job.server.spi.WindShardAllocationStrategy.ClusterLoadSnapshot;
import org.jspecify.annotations.NullMarked;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.RowMapper;
import tools.jackson.databind.json.JsonMapper;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * 逻辑分片的查询与围栏更新。按命名空间与应用隔离待领候选，领取比较旧代次，续租与释放还比较持有者。
 */
@NullMarked
public final class ShardRepository {

    private static final int INSERT_CHUNK_SIZE = 500;
    private static final String INSERT_PREFIX = "INSERT INTO wind_job_shard (run_id, shard_index, shard_total,"
            + " shard_parameter, target_worker_id, namespace, app_code, handler_name, status, attempt_epoch,"
            + " failure_count, failover_count, available_at, confirmed) VALUES ";
    private static final String COLUMNS = "s.run_id, s.shard_index, s.shard_total, s.shard_parameter, s.target_worker_id,"
            + " s.status, s.attempt_epoch, s.failure_count, s.failover_count, s.available_at, s.lease_owner,"
            + " s.claimed_at, s.lease_expire_at, s.deadline_at, s.confirmed";
    private static final String BY_RUN = " FROM wind_job_shard s WHERE s.run_id = ?";
    private static final String FENCE = " WHERE run_id = ? AND shard_index = ? AND attempt_epoch = ?"
            + " AND status = 'RUNNING' AND lease_owner = ?";
    private static final String RELEASE = "UPDATE wind_job_shard SET lease_owner = NULL, claimed_at = NULL,"
            + " lease_expire_at = NULL, deadline_at = NULL, confirmed = FALSE, status = ?";
    private static final RowMapper<ShardTask> MAPPER = (rs, row) -> map(rs);

    private final JdbcOperations jdbc;
    private final JsonMapper json;

    ShardRepository(JdbcOperations jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    public void insertAll(JobRun run, List<ShardTask> tasks) {
        if (tasks.isEmpty()) {
            return;
        }
        String runId = run.runId();
        String namespace = run.namespace();
        String appCode = run.appCode();
        String handlerName = run.definition().handlerName();
        for (int offset = 0; offset < tasks.size(); offset += INSERT_CHUNK_SIZE) {
            List<ShardTask> chunk = tasks.subList(offset, Math.min(tasks.size(), offset + INSERT_CHUNK_SIZE));
            String tuples = String.join(",", Collections.nCopies(chunk.size(),
                    "(?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, 0, ?, FALSE)"));
            Object[] args = new Object[chunk.size() * 10];
            int pos = 0;
            for (ShardTask task : chunk) {
                args[pos++] = runId;
                args[pos++] = task.shard().index();
                args[pos++] = task.shard().total();
                args[pos++] = task.shard().parameter();
                args[pos++] = task.targetWorkerId();
                args[pos++] = namespace;
                args[pos++] = appCode;
                args[pos++] = handlerName;
                args[pos++] = task.status().name();
                args[pos++] = task.availableAt().toEpochMilli();
            }
            jdbc.update(INSERT_PREFIX + tuples, args);
        }
    }

    public List<ShardTask> byRun(String runId) {
        return jdbc.query("SELECT " + COLUMNS + BY_RUN + " ORDER BY s.shard_index", MAPPER, runId);
    }

    public Page<ShardTask> list(String runId, int page, int size) {
        return Page.select(jdbc, COLUMNS, BY_RUN, "s.shard_index", MAPPER, page, size, runId);
    }

    public Set<ShardStatus> states(String runId) {
        return Set.copyOf(jdbc.query("SELECT DISTINCT s.status" + BY_RUN,
                (rs, row) -> ShardStatus.valueOf(rs.getString(1)), runId));
    }

    public Optional<ShardTask> lock(ShardAttemptId attemptId) {
        return jdbc.query("SELECT " + COLUMNS + BY_RUN + " AND s.shard_index = ? AND s.attempt_epoch = ?"
                        + " AND s.status = 'RUNNING' FOR UPDATE", MAPPER,
                attemptId.runId(), attemptId.shardIndex(), attemptId.attemptEpoch()).stream().findFirst();
    }

    /**
     * 一次查询所有挂起等待作用域的就绪处理器。结果只用于唤醒，实际发放仍受领取事务约束。
     *
     * @param scopes 当前有挂起轮询的命名空间与应用集合
     * @param now    校准后的探测时间
     * @return 按作用域归组的处理器名称，未就绪的作用域不返回
     */
    public Map<AppScope, Set<String>> readyHandlers(Set<AppScope> scopes, Instant now) {
        if (scopes.isEmpty()) {
            return Map.of();
        }
        Map<AppScope, Set<String>> ready = new HashMap<>();
        List<Object> args = new ArrayList<>(scopes.size() * 2 + 1);
        for (AppScope scope : scopes) {
            args.add(scope.namespace());
            args.add(scope.appCode());
        }
        args.add(now.toEpochMilli());
        String predicates = String.join(" OR ", Collections.nCopies(scopes.size(), "(namespace = ? AND app_code = ?)"));
        jdbc.query("SELECT DISTINCT namespace, app_code, handler_name FROM wind_job_shard WHERE (" + predicates + ")"
                + " AND status = 'PENDING' AND available_at <= ?", rs -> {
            AppScope scope = new AppScope(rs.getString("namespace"), rs.getString("app_code"));
            ready.computeIfAbsent(scope, key -> new HashSet<>()).add(rs.getString("handler_name"));
        }, args.toArray());
        return ready;
    }

    /**
     * 从运行快照读出执行输入。同一运行的定义在本批只反序列化一次。
     *
     * @param node  当前节点
     * @param now   领取时刻
     * @param limit 进入分配策略的候选数量上限
     * @return 满足命名空间、应用、时间、能力和目标约束的候选，最终归属仍由条件更新裁决
     */
    public List<Candidate> candidates(WorkerNode node, Instant now, int limit) {
        List<Object> args = new ArrayList<>();
        args.add(node.namespace());
        args.add(node.appCode());
        args.add(now.toEpochMilli());
        args.add(node.workerId());
        args.addAll(node.handlers());
        args.add(limit);
        String handlers = String.join(",", Collections.nCopies(node.handlers().size(), "?"));
        Map<String, WindJobDefinition> snapshots = new HashMap<>();
        return jdbc.query("SELECT " + COLUMNS + ", r.snapshot_json, r.scheduled_at FROM wind_job_shard s"
                        + " JOIN wind_job_run r ON r.run_id = s.run_id WHERE s.namespace = ? AND s.app_code = ?"
                        + " AND s.status = 'PENDING' AND s.available_at <= ?"
                        + " AND (s.target_worker_id IS NULL OR s.target_worker_id = ?)"
                        + " AND r.cancel_requested_at IS NULL AND s.handler_name IN (" + handlers + ")"
                        + " ORDER BY s.available_at, s.run_id, s.shard_index LIMIT ?", (rs, row) -> {
                    ShardTask task = map(rs);
                    WindJobDefinition snapshot = snapshots.get(task.runId());
                    if (snapshot == null) {
                        snapshot = json.readValue(rs.getString("snapshot_json"), WindJobDefinition.class);
                        snapshots.put(task.runId(), snapshot);
                    }
                    return new Candidate(task, snapshot, Millis.read(rs, "scheduled_at"));
                }, args.toArray());
    }

    /**
     * 按运行和节点汇总同一命名空间与应用内的有效租约，不把已到期但尚未清理的记录计入负载。
     *
     * @param namespace        命名空间标识
     * @param app              应用标识
     * @param workers          活跃节点数
     * @param workersByHandler 各处理器对应的活跃节点数
     * @param now              负载快照时刻
     * @return 分配策略所需的全局、按处理器与运行内持有量
     */
    public ClusterLoadSnapshot load(String namespace, String app, int workers, Map<String, Integer> workersByHandler,
                                    Instant now) {
        Map<String, Integer> totals = new HashMap<>();
        Map<String, Map<String, Integer>> runs = new HashMap<>();
        jdbc.query("SELECT run_id, lease_owner, COUNT(*) AS held FROM wind_job_shard"
                        + " WHERE namespace = ? AND app_code = ? AND status = 'RUNNING' AND lease_expire_at > ?"
                        + " GROUP BY run_id, lease_owner", rs -> {
                    String workerId = rs.getString("lease_owner");
                    int count = rs.getInt("held");
                    totals.merge(workerId, count, Integer::sum);
                    runs.computeIfAbsent(rs.getString("run_id"), key -> new HashMap<>()).put(workerId, count);
                }, namespace, app, now.toEpochMilli());
        return new ClusterLoadSnapshot(workers, workersByHandler, totals, runs);
    }

    /**
     * 只抢占仍待领取、代次尚未变化的行。跨副本竞争失败的行不能生成尝试。
     *
     * @param claimed 已计算新代次和租约的候选
     * @return 按传入顺序排列的受影响行数
     */
    public int[] claim(List<ShardTask> claimed) {
        return jdbc.batchUpdate("UPDATE wind_job_shard SET status = 'RUNNING', attempt_epoch = ?, lease_owner = ?,"
                        + " claimed_at = ?, lease_expire_at = ?, deadline_at = ? WHERE run_id = ? AND shard_index = ?"
                        + " AND attempt_epoch = ? AND status = 'PENDING' AND (target_worker_id IS NULL OR target_worker_id = ?)",
                claimed.stream().map(task -> new Object[]{task.attemptEpoch(), task.leaseOwner(), Millis.of(task.claimedAt()),
                        Millis.of(task.leaseExpireAt()), Millis.of(task.deadlineAt()), task.runId(), task.shard().index(),
                        task.attemptEpoch() - 1, task.leaseOwner()}).toList());
    }

    /**
     * 锁定节点持有的分片直至本轮心跳提交，确保日志、确认与续租落在同一代次。
     *
     * @param namespace 所属命名空间
     * @param app       所属应用
     * @param workerId  进程标识
     * @return 此节点尚未释放的所有租约
     */
    public List<ShardTask> lockHeld(String namespace, String app, String workerId) {
        return jdbc.query("SELECT " + COLUMNS + " FROM wind_job_shard s WHERE s.namespace = ? AND s.app_code = ?"
                        + " AND s.lease_owner = ? AND s.status = 'RUNNING' ORDER BY s.run_id, s.shard_index FOR UPDATE",
                MAPPER, namespace, app, workerId);
    }

    /**
     * 确认收到领取响应。停止中的分片保留原到期时间，不再续租。
     *
     * @param expiries 已在本事务锁定的分片与期望到期时刻
     */
    public void confirm(Map<ShardTask, Instant> expiries) {
        if (expiries.isEmpty()) {
            return;
        }
        List<Object[]> rows = new ArrayList<>(expiries.size());
        expiries.forEach((task, until) -> rows.add(new Object[]{until.toEpochMilli(), task.runId(),
                task.shard().index(), task.attemptEpoch(), task.leaseOwner()}));
        jdbc.batchUpdate("UPDATE wind_job_shard SET confirmed = TRUE, lease_expire_at = GREATEST(lease_expire_at, ?)"
                + FENCE, rows);
    }

    /**
     * 收回未确认的领取，保留代次和两种计数。对应尝试必须在同一事务中结算。
     *
     * @param tasks 已锁定且超过宽限期的分片
     */
    public void reclaimUnconfirmed(List<ShardTask> tasks) {
        if (!tasks.isEmpty()) {
            jdbc.batchUpdate(RELEASE + FENCE + " AND confirmed = FALSE", tasks.stream()
                    .map(task -> new Object[]{ShardStatus.PENDING.name(), task.runId(), task.shard().index(),
                            task.attemptEpoch(), task.leaseOwner()}).toList());
        }
    }

    /**
     * 根据当前代次与持有者清除租约，写入领域裁决的可用时间和重试计数。
     *
     * @param held 锁定的旧租约
     * @param next 释放后的分片
     * @return 围栏匹配且写入成功时为 true
     */
    public boolean release(ShardTask held, ShardTask next) {
        return jdbc.update(RELEASE + ", failure_count = ?, failover_count = ?, available_at = ?" + FENCE,
                next.status().name(), next.failureCount(), next.failoverCount(), next.availableAt().toEpochMilli(),
                held.runId(), held.shard().index(), held.attemptEpoch(), held.leaseOwner()) == 1;
    }

    /**
     * 按分片主键顺序等待在途心跳结束，再取消仍待领取的分片，覆盖同时归还的孤儿租约。
     *
     * @param runId 已在事务内锁定并标记取消的运行
     */
    public void cancelPending(String runId) {
        jdbc.queryForList("SELECT shard_index FROM wind_job_shard WHERE run_id = ? ORDER BY shard_index FOR UPDATE",
                Integer.class, runId);
        jdbc.update("UPDATE wind_job_shard SET status = 'CANCELLED' WHERE run_id = ? AND status = 'PENDING'", runId);
    }

    /**
     * 定向分片不能由其他节点接手，只扫描进程声明已经清理的未领取目标。
     *
     * @param limit 单轮处理的运行数上限
     * @return 需要在运行锁内复核的运行标识
     */
    public List<String> missingTargets(int limit) {
        return jdbc.queryForList("SELECT DISTINCT s.run_id FROM wind_job_shard s"
                + " WHERE s.status = 'PENDING' AND s.target_worker_id IS NOT NULL"
                + " AND NOT EXISTS (SELECT 1 FROM wind_job_worker w WHERE w.namespace = s.namespace"
                + " AND w.app_code = s.app_code AND w.worker_id = s.target_worker_id) LIMIT ?", String.class, limit);
    }

    /**
     * 无人领取的广播分片没有尝试历史。目标已经重新注册或分片已被领取时保留原状态。
     *
     * @param runId 已锁定的定向运行
     * @return 因目标消失而失败的分片数
     */
    public int failMissingTargets(String runId) {
        return jdbc.update("UPDATE wind_job_shard SET status = 'FAILED' WHERE run_id = ? AND status = 'PENDING'"
                + " AND target_worker_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM wind_job_worker w"
                + " WHERE w.namespace = wind_job_shard.namespace AND w.app_code = wind_job_shard.app_code"
                + " AND w.worker_id = wind_job_shard.target_worker_id)", runId);
    }

    /**
     * 按已终结运行主键前缀批量清理分片记录，调用方须确保目标运行已进入终态。
     *
     * @param runIds 待清理的已终结运行标识集合
     */
    public void deleteByRunIds(List<String> runIds) {
        if (!runIds.isEmpty()) {
            String slots = String.join(",", Collections.nCopies(runIds.size(), "?"));
            jdbc.update("DELETE FROM wind_job_shard WHERE run_id IN (" + slots + ")", runIds.toArray());
        }
    }

    /**
     * 仅扫描失联裁决所需的身份，避免在周期扫描中加载分片参数。
     *
     * @param now   到期判定时刻
     * @param limit 本批上限
     * @return 待复核的租约，扫描本身不加锁
     */
    public List<ExpiredLease> expired(Instant now, int limit) {
        return jdbc.query("SELECT namespace, app_code, lease_owner, run_id, shard_index, attempt_epoch FROM wind_job_shard"
                        + " WHERE status = 'RUNNING' AND lease_expire_at <= ? ORDER BY lease_expire_at LIMIT ?",
                (rs, row) -> new ExpiredLease(rs.getString("namespace"), rs.getString("app_code"),
                        rs.getString("lease_owner"),
                        new ShardAttemptId(rs.getString("run_id"), rs.getInt("shard_index"), rs.getLong("attempt_epoch"))),
                now.toEpochMilli(), limit);
    }

    /**
     * 统计当前集群范围内已到达可领取时刻但尚未被领取的待执行分片积压数与最老到期滞后时长。
     *
     * @param now 集群权威当前时刻
     * @return 待领取到期分片数与最老到期滞后毫秒数（无积压时均为 0）
     */
    public DueBacklog dueBacklog(Instant now) {
        long nowMillis = now.toEpochMilli();
        DueBacklog result = jdbc.queryForObject(
                "SELECT COUNT(*) AS due_count, MIN(available_at) AS oldest_available"
                        + " FROM wind_job_shard WHERE status = 'PENDING' AND available_at <= ?",
                (rs, row) -> {
                    long count = rs.getLong("due_count");
                    long oldest = rs.getLong("oldest_available");
                    if (count <= 0 || rs.wasNull()) {
                        return DueBacklog.EMPTY;
                    }
                    return new DueBacklog(count, Math.max(0L, nowMillis - oldest));
                },
                nowMillis);
        return result == null ? DueBacklog.EMPTY : result;
    }

    /**
     * 集群已到期未领分片积压快照。
     *
     * @param dueShards       已到达 {@code availableAt} 仍处于 {@code PENDING} 的分片总数
     * @param oldestLagMillis 最早到期分片的等待滞后毫秒数，无积压时为 0
     */
    public record DueBacklog(long dueShards, long oldestLagMillis) {
        public static final DueBacklog EMPTY = new DueBacklog(0L, 0L);
    }

    /**
     * 过期扫描捕获的持有者与代次，可能在回收前已发生变化。
     */
    public record ExpiredLease(String namespace, String appCode, String workerId, ShardAttemptId attemptId) {
    }

    private static ShardTask map(ResultSet rs) throws SQLException {
        WindJobShard shard = WindJobShard.of(rs.getInt("shard_index"), rs.getInt("shard_total"),
                rs.getString("shard_parameter"));
        return new ShardTask(rs.getString("run_id"), shard, rs.getString("target_worker_id"),
                ShardStatus.valueOf(rs.getString("status")), rs.getLong("attempt_epoch"), rs.getInt("failure_count"),
                rs.getInt("failover_count"), Millis.read(rs, "available_at"), rs.getString("lease_owner"),
                Millis.readNullable(rs, "claimed_at"), Millis.readNullable(rs, "lease_expire_at"),
                Millis.readNullable(rs, "deadline_at"), rs.getBoolean("confirmed"));
    }

    /**
     * 领取所需的冻结输入，避免按分片回查定义和业务时间窗。
     */
    public record Candidate(ShardTask task, WindJobDefinition definition, Instant scheduledAt) {
    }
}
