package com.wind.tianshu.server.store;

import com.wind.tianshu.server.domain.Attempt;
import com.wind.tianshu.server.domain.enums.AttemptOutcome;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Instant;
import java.util.List;

/**
 * 执行尝试的持久化。尝试只追加：领取时插入，结束时写入一次结果。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public final class AttemptRepository {

    private final JdbcTemplate jdbc;

    public AttemptRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insertAll(List<Attempt> attempts) {
        jdbc.batchUpdate("INSERT INTO tianshu_attempt (run_id, shard_index, attempt_no, worker_id, started_at)"
                        + " VALUES (?, ?, ?, ?, ?)",
                attempts.stream().map(attempt -> new Object[]{attempt.runId(), attempt.shardIndex(),
                        attempt.attemptNo(), attempt.workerId(), attempt.startedAt().toEpochMilli()}).toList());
    }

    /**
     * 写入尝试结果；已经结束的尝试保持不变。
     *
     * @param runId      运行标识
     * @param shardIndex 分片序号
     * @param attemptNo  执行序号
     * @param outcome    结果
     * @param error      摘要
     * @param endedAt    结束时刻
     */
    public void finish(String runId, int shardIndex, int attemptNo, AttemptOutcome outcome, @Nullable String error,
                       Instant endedAt) {
        jdbc.update("UPDATE tianshu_attempt SET outcome = ?, error = ?, ended_at = ?"
                        + " WHERE run_id = ? AND shard_index = ? AND attempt_no = ? AND ended_at IS NULL",
                outcome.name(), Attempt.truncate(error), endedAt.toEpochMilli(), runId, shardIndex, attemptNo);
    }

    public List<Attempt> listByShard(String runId, int shardIndex) {
        return jdbc.query("SELECT run_id, shard_index, attempt_no, worker_id, started_at, ended_at, outcome, error"
                        + " FROM tianshu_attempt WHERE run_id = ? AND shard_index = ? ORDER BY attempt_no",
                (rs, rowNum) -> {
                    String outcome = rs.getString("outcome");
                    return new Attempt(rs.getString("run_id"), rs.getInt("shard_index"), rs.getInt("attempt_no"),
                            rs.getString("worker_id"), Millis.read(rs, "started_at"),
                            Millis.readNullable(rs, "ended_at"),
                            outcome == null ? null : AttemptOutcome.valueOf(outcome), rs.getString("error"));
                }, runId, shardIndex);
    }
}
