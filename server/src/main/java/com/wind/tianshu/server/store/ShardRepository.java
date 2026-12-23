package com.wind.tianshu.server.store;

import com.wind.tianshu.server.domain.JobConfig;
import com.wind.tianshu.server.domain.JobKey;
import com.wind.tianshu.server.domain.Shard;
import com.wind.tianshu.server.domain.enums.ShardState;
import org.jspecify.annotations.NullMarked;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * 分片的持久化。所有状态变化都以「读到的状态与执行序号」为条件更新，
 * 并发的 Server 只有一方能成功，失败方据返回值放弃本次变化。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public final class ShardRepository {

    private static final String COLUMNS = "s.run_id, s.shard_index, s.app, s.job_name, s.handler, s.parameter, s.state,"
            + " s.attempt_no, s.failure_count, s.worker_id, s.claimed_at, s.lease_until, s.deadline_at, s.available_at";

    private static final String UPDATE = "UPDATE tianshu_shard SET state = ?, attempt_no = ?, failure_count = ?,"
            + " worker_id = ?, claimed_at = ?, lease_until = ?, deadline_at = ?, available_at = ?"
            + " WHERE run_id = ? AND shard_index = ? AND state = ? AND attempt_no = ?";

    private static final RowMapper<Shard> MAPPER = (rs, rowNum) -> map(rs);

    private final JdbcTemplate jdbc;

    private final ConfigCodec codec;

    public ShardRepository(JdbcTemplate jdbc, ConfigCodec codec) {
        this.jdbc = jdbc;
        this.codec = codec;
    }

    public void insertAll(List<Shard> shards) {
        jdbc.batchUpdate("INSERT INTO tianshu_shard (run_id, shard_index, app, job_name, handler, parameter, state,"
                        + " attempt_no, failure_count, worker_id, claimed_at, lease_until, deadline_at, available_at)"
                        + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                shards.stream().map(shard -> new Object[]{shard.runId(), shard.shardIndex(), shard.jobKey().app(),
                        shard.jobKey().name(), shard.handler(), shard.parameter(), shard.state().name(),
                        shard.attemptNo(), shard.failureCount(), shard.workerId(), Millis.of(shard.claimedAt()),
                        Millis.of(shard.leaseUntil()), Millis.of(shard.deadline()),
                        shard.availableAt().toEpochMilli()}).toList());
    }

    public List<Shard> listByRun(String runId) {
        return jdbc.query("SELECT " + COLUMNS + " FROM tianshu_shard s WHERE s.run_id = ? ORDER BY s.shard_index",
                MAPPER, runId);
    }

    public Optional<Shard> find(String runId, int shardIndex) {
        return jdbc.query("SELECT " + COLUMNS + " FROM tianshu_shard s WHERE s.run_id = ? AND s.shard_index = ?",
                MAPPER, runId, shardIndex).stream().findFirst();
    }

    /**
     * 统计可领取分片数，用于计算每次领取的均衡上限。
     *
     * @param app      应用名称
     * @param handlers 处理器名称，不能为空
     * @param now      当前时刻
     * @return 可领取分片数
     */
    public int countClaimable(String app, Set<String> handlers, Instant now) {
        List<Object> args = claimableArgs(app, handlers, now);
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM tianshu_shard s JOIN tianshu_run r ON r.run_id = s.run_id"
                + claimableCondition(handlers.size()), Integer.class, args.toArray());
        return count == null ? 0 : count;
    }

    /**
     * 统计应用内这些处理器的运行中分片数，以及其中由指定 Worker 持有的数量，用于计算领取均衡上限。
     *
     * @param app      应用名称
     * @param handlers 处理器名称，不能为空
     * @param workerId Worker 标识
     * @return 运行中分片统计
     */
    public RunningStats runningStats(String app, Set<String> handlers, String workerId) {
        if (handlers.isEmpty()) {
            throw new IllegalArgumentException("handlers 不能为空");
        }
        List<Object> args = new ArrayList<>();
        args.add(workerId);
        args.add(app);
        args.addAll(handlers);
        return Objects.requireNonNull(jdbc.queryForObject("SELECT COUNT(*) AS total,"
                        + " COALESCE(SUM(CASE WHEN worker_id = ? THEN 1 ELSE 0 END), 0) AS held"
                        + " FROM tianshu_shard WHERE app = ? AND state = 'RUNNING' AND handler IN ("
                        + String.join(", ", Collections.nCopies(handlers.size(), "?")) + ")",
                (rs, rowNum) -> new RunningStats(rs.getInt("total"), rs.getInt("held")), args.toArray()));
    }

    /**
     * 读取可领取分片及其运行的配置快照与计划时刻；已请求取消的运行不再发放。
     *
     * @param app      应用名称
     * @param handlers 处理器名称，不能为空
     * @param now      当前时刻
     * @param limit    最多返回条数
     * @return 候选分片，按可领取时刻排序
     */
    public List<ClaimCandidate> findClaimable(String app, Set<String> handlers, Instant now, int limit) {
        List<Object> args = claimableArgs(app, handlers, now);
        args.add(limit);
        Map<String, JobConfig> configs = new HashMap<>();
        return jdbc.query("SELECT " + COLUMNS + ", r.config AS run_config, r.scheduled_at AS run_scheduled_at"
                        + " FROM tianshu_shard s JOIN tianshu_run r ON r.run_id = s.run_id"
                        + claimableCondition(handlers.size()) + " ORDER BY s.available_at, s.run_id, s.shard_index LIMIT ?",
                (rs, rowNum) -> {
                    Shard shard = map(rs);
                    String json = rs.getString("run_config");
                    JobConfig config = configs.computeIfAbsent(shard.runId(), runId -> codec.read(json));
                    return new ClaimCandidate(shard, config, Millis.read(rs, "run_scheduled_at"));
                }, args.toArray());
    }

    /**
     * 以 {@code expected} 的状态与执行序号为条件，写入 {@code next}。
     *
     * @param expected 读到的分片
     * @param next     变化后的分片
     * @return 条件满足并写入时为 {@code true}
     */
    public boolean update(Shard expected, Shard next) {
        return jdbc.update(UPDATE, updateArgs(expected, next)) == 1;
    }

    /**
     * 批量条件更新，各条之间互不影响。
     *
     * @param changes 读到的分片与变化后的分片
     * @return 与输入顺序一致的写入结果
     */
    public List<Boolean> updateAll(List<Change> changes) {
        if (changes.isEmpty()) {
            return List.of();
        }
        int[] rows = jdbc.batchUpdate(UPDATE, changes.stream().map(change -> updateArgs(change.expected(),
                change.next())).toList());
        List<Boolean> results = new ArrayList<>(rows.length);
        for (int row : rows) {
            results.add(row == 1);
        }
        return results;
    }

    /**
     * @param workerId Worker 标识
     * @return 该 Worker 持有的运行中分片
     */
    public List<Shard> findRunningByWorker(String workerId) {
        return jdbc.query("SELECT " + COLUMNS + " FROM tianshu_shard s WHERE s.worker_id = ? AND s.state = 'RUNNING'",
                MAPPER, workerId);
    }

    /**
     * @param now   当前时刻
     * @param limit 最多返回条数
     * @return 租约已到期的运行中分片
     */
    public List<Shard> findLeaseExpired(Instant now, int limit) {
        return jdbc.query("SELECT " + COLUMNS + " FROM tianshu_shard s WHERE s.state = 'RUNNING' AND s.lease_until < ?"
                + " ORDER BY s.lease_until LIMIT ?", MAPPER, now.toEpochMilli(), limit);
    }

    /**
     * @param limit 最多返回条数
     * @return 运行已请求取消但仍待领取的分片
     */
    public List<Shard> findPendingOfCancelledRuns(int limit) {
        return jdbc.query("SELECT " + COLUMNS + " FROM tianshu_shard s JOIN tianshu_run r ON r.run_id = s.run_id"
                + " WHERE s.state = 'PENDING' AND r.cancel_requested = TRUE LIMIT ?", MAPPER, limit);
    }

    private static String claimableCondition(int handlerCount) {
        return " WHERE s.app = ? AND s.state = 'PENDING' AND s.available_at <= ? AND r.cancel_requested = FALSE"
                + " AND s.handler IN (" + String.join(", ", Collections.nCopies(handlerCount, "?")) + ")";
    }

    private static List<Object> claimableArgs(String app, Set<String> handlers, Instant now) {
        if (handlers.isEmpty()) {
            throw new IllegalArgumentException("handlers 不能为空");
        }
        List<Object> args = new ArrayList<>();
        args.add(app);
        args.add(now.toEpochMilli());
        args.addAll(handlers);
        return args;
    }

    private static Object[] updateArgs(Shard expected, Shard next) {
        return new Object[]{next.state().name(), next.attemptNo(), next.failureCount(), next.workerId(),
                Millis.of(next.claimedAt()), Millis.of(next.leaseUntil()), Millis.of(next.deadline()),
                next.availableAt().toEpochMilli(), expected.runId(), expected.shardIndex(), expected.state().name(),
                expected.attemptNo()};
    }

    private static Shard map(ResultSet rs) throws SQLException {
        return new Shard(rs.getString("run_id"), rs.getInt("shard_index"),
                new JobKey(rs.getString("app"), rs.getString("job_name")), rs.getString("handler"),
                rs.getString("parameter"), ShardState.valueOf(rs.getString("state")), rs.getInt("attempt_no"),
                rs.getInt("failure_count"), rs.getString("worker_id"), Millis.readNullable(rs, "claimed_at"),
                Millis.readNullable(rs, "lease_until"), Millis.readNullable(rs, "deadline_at"),
                Millis.read(rs, "available_at"));
    }

    /**
     * 可领取的分片及发放时需要的运行信息。
     *
     * @param shard         待领取分片
     * @param config        运行的配置快照
     * @param scheduledTime 运行的计划触发时刻
     */
    public record ClaimCandidate(Shard shard, JobConfig config, Instant scheduledTime) {
    }

    /**
     * 运行中分片统计。
     *
     * @param total        运行中分片总数
     * @param heldByWorker 其中由指定 Worker 持有的数量
     */
    public record RunningStats(int total, int heldByWorker) {
    }

    /**
     * 一次条件更新。
     *
     * @param expected 读到的分片
     * @param next     变化后的分片
     */
    public record Change(Shard expected, Shard next) {
    }
}
