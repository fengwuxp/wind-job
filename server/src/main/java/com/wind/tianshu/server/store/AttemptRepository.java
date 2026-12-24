package com.wind.tianshu.server.store;

import com.wind.tianshu.core.enums.AttemptStatus;
import com.wind.tianshu.core.protocol.ShardAttemptId;
import com.wind.tianshu.server.domain.AttemptLogs;
import com.wind.tianshu.server.domain.ShardTask;
import com.wind.tianshu.server.domain.TaskAttempt;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.JdbcOperations;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * 按代次追加执行历史。写操作持有分片锁，终态不接受日志或结果覆盖。
 */
@NullMarked
public final class AttemptRepository {

    private static final String KEY = " WHERE run_id = ? AND shard_index = ? AND attempt_epoch = ?";
    private static final String FINISH = "UPDATE tianshu_attempt SET status = ?, error_message = ?, completed_at = ?"
            + KEY + " AND status = 'RUNNING'";

    private final JdbcOperations jdbc;
    private final JsonMapper json;

    AttemptRepository(JdbcOperations jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    public void insertAll(List<TaskAttempt> attempts) {
        if (!attempts.isEmpty()) {
            jdbc.batchUpdate("INSERT INTO tianshu_attempt (run_id, shard_index, attempt_epoch, worker_id,"
                            + " status, started_at, trace_id) VALUES (?, ?, ?, ?, 'RUNNING', ?, ?)",
                    attempts.stream().map(attempt -> new Object[]{attempt.runId(), attempt.shardIndex(),
                            attempt.attemptEpoch(), attempt.workerId(), attempt.startedAt().toEpochMilli(),
                            attempt.traceId()}).toList());
        }
    }

    /**
     * 仅写入首次终态，调用方须持有对应分片锁。
     *
     * @param attemptId 本次结算的分片尝试标识
     * @param status    已裁决的尝试结果
     * @param error     失败说明，成功时可空
     * @param now       结算时刻
     * @throws IllegalStateException 未找到对应的在途尝试，需要回滚分片变化
     */
    public void finish(ShardAttemptId attemptId, AttemptStatus status, @Nullable String error, Instant now) {
        if (jdbc.update(FINISH, status.name(), error, now.toEpochMilli(), attemptId.runId(), attemptId.shardIndex(),
                attemptId.attemptEpoch()) != 1) {
            throw new IllegalStateException("分片与在途尝试不一致");
        }
    }

    /**
     * 批量标记未确认的领取。缺少送达证据时结果保持未知。
     *
     * @param tasks 已在当前事务收回的孤儿租约
     * @param now 收回时刻
     */
    public void finishUndelivered(List<ShardTask> tasks, Instant now) {
        if (!tasks.isEmpty()) {
            jdbc.batchUpdate(FINISH, tasks.stream().map(task -> new Object[]{AttemptStatus.LOST.name(),
                    "领取响应未确认", now.toEpochMilli(), task.runId(), task.shard().index(), task.attemptEpoch()}).toList());
        }
    }

    /**
     * 每个代次一个有界 JSON 数组，整批读取后统一写回。调用方必须先锁定并核对分片归属。
     *
     * @param chunks 已通过围栏的非空增量，同一代次已合并
     */
    public void appendLogs(Map<ShardAttemptId, List<String>> batches) {
        if (batches.isEmpty()) {
            return;
        }
        String slots = String.join(",", Collections.nCopies(batches.size(), "(?,?,?)"));
        List<Object> keys = new ArrayList<>();
        for (ShardAttemptId attemptId : batches.keySet()) {
            keys.add(attemptId.runId());
            keys.add(attemptId.shardIndex());
            keys.add(attemptId.attemptEpoch());
        }
        List<Object[]> updates = jdbc.query("SELECT run_id, shard_index, attempt_epoch, logs_json FROM tianshu_attempt"
                + " WHERE status = 'RUNNING' AND (run_id, shard_index, attempt_epoch) IN (" + slots + ")", (rs, row) -> {
            ShardAttemptId attemptId = new ShardAttemptId(rs.getString("run_id"), rs.getInt("shard_index"),
                    rs.getLong("attempt_epoch"));
            AttemptLogs merged = decode(rs.getString("logs_json")).append(batches.get(attemptId));
            return new Object[]{json.writeValueAsString(merged.lines()), attemptId.runId(),
                    attemptId.shardIndex(), attemptId.attemptEpoch()};
        }, keys.toArray());
        if (!updates.isEmpty()) {
            jdbc.batchUpdate("UPDATE tianshu_attempt SET logs_json = ?" + KEY + " AND status = 'RUNNING'", updates);
        }
    }

    /**
     * 读取指定分片尝试的日志副本。
     *
     * @param attemptId 分片尝试唯一身份
     * @return 未找到尝试时为空，已存在但无日志时返回零行的副本
     */
    public Optional<AttemptLogs> logs(ShardAttemptId attemptId) {
        return jdbc.query("SELECT logs_json FROM tianshu_attempt" + KEY, (rs, row) -> decode(rs.getString(1)),
                attemptId.runId(), attemptId.shardIndex(), attemptId.attemptEpoch()).stream().findFirst();
    }

    public Page<TaskAttempt> list(String runId, int index, int page, int size) {
        return Page.select(jdbc, "run_id, shard_index, attempt_epoch, worker_id, status, started_at,"
                        + " completed_at, error_message, trace_id",
                "FROM tianshu_attempt WHERE run_id = ? AND shard_index = ?", "attempt_epoch",
                (rs, row) -> new TaskAttempt(runId, index, rs.getLong("attempt_epoch"), rs.getString("worker_id"),
                        AttemptStatus.valueOf(rs.getString("status")), Millis.read(rs, "started_at"),
                        Millis.readNullable(rs, "completed_at"), rs.getString("error_message"), rs.getString("trace_id")),
                page, size, runId, index);
    }

    /**
     * 按已终结运行主键前缀批量清理尝试及日志记录，调用方须确保目标运行已进入终态。
     *
     * @param runIds 待清理的已终结运行标识集合
     */
    public void deleteByRunIds(List<String> runIds) {
        if (!runIds.isEmpty()) {
            String slots = String.join(",", Collections.nCopies(runIds.size(), "?"));
            jdbc.update("DELETE FROM tianshu_attempt WHERE run_id IN (" + slots + ")", runIds.toArray());
        }
    }

    private AttemptLogs decode(@Nullable String value) {
        if (value == null) {
            return new AttemptLogs(List.of());
        }
        return new AttemptLogs(List.of(json.readValue(value, String[].class)));
    }
}
