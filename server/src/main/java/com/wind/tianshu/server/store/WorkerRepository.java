package com.wind.tianshu.server.store;

import com.wind.tianshu.server.domain.WorkerInstance;
import org.jspecify.annotations.NullMarked;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

/**
 * Worker 心跳观察的持久化。处理器名称不含逗号，以逗号拼接保存。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public final class WorkerRepository {

    private final JdbcTemplate jdbc;

    public WorkerRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * 保存最近一次心跳观察。
     *
     * @param worker 观察到的实例
     */
    public void save(WorkerInstance worker) {
        String handlers = String.join(",", worker.handlers().stream().sorted().toList());
        int rows = jdbc.update("UPDATE tianshu_worker SET handlers = ?, capacity = ?, last_heartbeat = ?"
                        + " WHERE app = ? AND worker_id = ?", handlers, worker.capacity(),
                worker.lastHeartbeat().toEpochMilli(), worker.app(), worker.workerId());
        if (rows == 1) {
            return;
        }
        try {
            jdbc.update("INSERT INTO tianshu_worker (app, worker_id, handlers, capacity, last_heartbeat)"
                            + " VALUES (?, ?, ?, ?, ?)", worker.app(), worker.workerId(), handlers, worker.capacity(),
                    worker.lastHeartbeat().toEpochMilli());
        } catch (DuplicateKeyException e) {
            // 同一 Worker 的并发心跳先插入了记录，这一次的观察时刻相差无几，忽略即可。
        }
    }

    /**
     * @param app   应用名称
     * @param since 心跳时刻下限
     * @return 该时刻之后有心跳的 Worker 数
     */
    public int countActive(String app, Instant since) {
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM tianshu_worker WHERE app = ? AND last_heartbeat >= ?",
                Integer.class, app, since.toEpochMilli());
        return count == null ? 0 : count;
    }

    public List<WorkerInstance> list(String app) {
        return jdbc.query("SELECT app, worker_id, handlers, capacity, last_heartbeat FROM tianshu_worker WHERE app = ?"
                        + " ORDER BY worker_id",
                (rs, rowNum) -> new WorkerInstance(rs.getString("app"), rs.getString("worker_id"),
                        parseHandlers(rs.getString("handlers")), rs.getInt("capacity"),
                        Millis.read(rs, "last_heartbeat")), app);
    }

    /**
     * @param before 心跳时刻上限
     * @return 删除的记录数
     */
    public int deleteStale(Instant before) {
        return jdbc.update("DELETE FROM tianshu_worker WHERE last_heartbeat < ?", before.toEpochMilli());
    }

    private static Set<String> parseHandlers(String value) {
        if (value.isEmpty()) {
            return Set.of();
        }
        return Set.copyOf(Arrays.asList(value.split(",")));
    }
}
