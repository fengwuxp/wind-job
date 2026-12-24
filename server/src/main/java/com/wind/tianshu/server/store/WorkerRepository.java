package com.wind.tianshu.server.store;

import com.wind.tianshu.server.domain.WorkerNode;
import org.jspecify.annotations.NullMarked;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.RowMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * 持久化进程声明及最后心跳。所有身份查询都包含应用，避免跨应用复用同一节点名。
 */
@NullMarked
public final class WorkerRepository {

    private static final String COLUMNS = "app_code, worker_id, handlers, capacity, last_heartbeat_at";
    private static final String KEY = " WHERE app_code = ? AND worker_id = ?";
    private static final String ACTIVE = "FROM tianshu_worker WHERE app_code = ? AND last_heartbeat_at >= ?";

    private final JdbcOperations jdbc;
    private final JsonMapper json;
    private final RowMapper<WorkerNode> mapper;

    WorkerRepository(JdbcOperations jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
        mapper = (rs, row) -> new WorkerNode(rs.getString("app_code"), rs.getString("worker_id"),
                Set.of(json.readValue(rs.getString("handlers"), String[].class)), rs.getInt("capacity"),
                Millis.read(rs, "last_heartbeat_at"));
    }

    /**
     * 并发首次注册由主键裁决。每次注册重置心跳序号，替换处理器集合和容量。
     *
     * @param node 节点最新声明
     */
    public void save(WorkerNode node) {
        String handlers = json.writeValueAsString(node.handlers());
        long time = node.lastHeartbeatAt().toEpochMilli();
        String update = "UPDATE tianshu_worker SET handlers = ?, capacity = ?, heartbeat_seq = 0,"
                + " last_heartbeat_at = GREATEST(last_heartbeat_at, ?)" + KEY;
        if (jdbc.update(update, handlers, node.capacity(), time, node.appCode(), node.workerId()) == 1) {
            return;
        }
        try {
            jdbc.update("INSERT INTO tianshu_worker (" + COLUMNS + ") VALUES (?, ?, ?, ?, ?)",
                    node.appCode(), node.workerId(), handlers, node.capacity(), time);
        } catch (DuplicateKeyException race) {
            if (jdbc.update(update, handlers, node.capacity(), time, node.appCode(), node.workerId()) != 1) {
                throw race;
            }
        }
    }

    public Optional<WorkerNode> lock(String app, String workerId) {
        return jdbc.query("SELECT " + COLUMNS + " FROM tianshu_worker" + KEY + " FOR UPDATE", mapper,
                app, workerId).stream().findFirst();
    }

    /**
     * 锁定进程记录，使心跳对账、领取和重新注册在同一节点上串行。
     *
     * @param app 所属应用
     * @param workerId 注册时的进程标识
     * @return 当前注册会话的心跳序号，未注册时为空
     */
    public Optional<Long> lockHeartbeatSequence(String app, String workerId) {
        return jdbc.queryForList("SELECT heartbeat_seq FROM tianshu_worker" + KEY + " FOR UPDATE", Long.class,
                app, workerId).stream().findFirst();
    }

    /**
     * 在已锁定节点且确认序号未回退后，记录本批心跳并单调推进在线窗口。
     *
     * @param app 所属应用
     * @param workerId 注册时的进程标识
     * @param sequence 已受理的心跳序号
     * @param now 心跳裁决时刻
     */
    public void heartbeat(String app, String workerId, long sequence, Instant now) {
        jdbc.update("UPDATE tianshu_worker SET heartbeat_seq = ?, last_heartbeat_at = GREATEST(last_heartbeat_at, ?)" + KEY,
                sequence, now.toEpochMilli(), app, workerId);
    }

    public List<WorkerNode> active(String app, Instant since) {
        return jdbc.query("SELECT " + COLUMNS + " " + ACTIVE + " ORDER BY worker_id", mapper, app, since.toEpochMilli());
    }

    public Page<WorkerNode> list(String app, Instant since, int page, int size) {
        return Page.select(jdbc, COLUMNS, ACTIVE, "worker_id", mapper, page, size, app, since.toEpochMilli());
    }

    public void remove(String app, String workerId) {
        jdbc.update("DELETE FROM tianshu_worker" + KEY, app, workerId);
    }

    public void deleteStale(Instant before) {
        jdbc.update("DELETE FROM tianshu_worker WHERE last_heartbeat_at < ?", before.toEpochMilli());
    }
}
