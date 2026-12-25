package com.wind.job.server.store;

import com.wind.job.core.protocol.ProtocolPreconditions;
import com.wind.job.server.domain.WorkerNode;
import org.jspecify.annotations.NullMarked;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.RowMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * 持久化进程声明及最后心跳。所有身份查询都包含命名空间与应用，避免跨空间或跨应用复用同一节点名。
 */
@NullMarked
public final class WorkerRepository {

    private static final String COLUMNS = "namespace, app_code, worker_id, handlers, capacity, last_heartbeat_at";
    private static final String KEY = " WHERE namespace = ? AND app_code = ? AND worker_id = ?";
    private static final String ACTIVE = "FROM wind_job_worker WHERE namespace = ? AND app_code = ? AND last_heartbeat_at >= ?";

    private final JdbcOperations jdbc;
    private final JsonMapper json;
    private final RowMapper<WorkerNode> mapper;

    WorkerRepository(JdbcOperations jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
        mapper = (rs, row) -> new WorkerNode(rs.getString("namespace"), rs.getString("app_code"),
                rs.getString("worker_id"), Set.of(json.readValue(rs.getString("handlers"), String[].class)),
                rs.getInt("capacity"), Millis.read(rs, "last_heartbeat_at"));
    }

    /**
     * 并发首次注册由主键裁决。每次注册重置心跳序号，替换处理器集合和容量。
     *
     * @param node 节点最新声明
     */
    public void save(WorkerNode node) {
        String handlers = json.writeValueAsString(node.handlers());
        long time = node.lastHeartbeatAt().toEpochMilli();
        String update = "UPDATE wind_job_worker SET handlers = ?, capacity = ?, heartbeat_seq = 0,"
                + " last_heartbeat_at = GREATEST(last_heartbeat_at, ?)" + KEY;
        if (jdbc.update(update, handlers, node.capacity(), time, node.namespace(), node.appCode(), node.workerId()) == 1) {
            return;
        }
        try {
            jdbc.update("INSERT INTO wind_job_worker (" + COLUMNS + ") VALUES (?, ?, ?, ?, ?, ?)",
                    node.namespace(), node.appCode(), node.workerId(), handlers, node.capacity(), time);
        } catch (DuplicateKeyException race) {
            if (jdbc.update(update, handlers, node.capacity(), time, node.namespace(), node.appCode(), node.workerId()) != 1) {
                throw race;
            }
        }
    }

    public Optional<WorkerNode> lock(String app, String workerId) {
        return lock(ProtocolPreconditions.DEFAULT_NAMESPACE, app, workerId);
    }

    public Optional<WorkerNode> lock(String namespace, String app, String workerId) {
        return jdbc.query("SELECT " + COLUMNS + " FROM wind_job_worker" + KEY + " FOR UPDATE", mapper,
                namespace, app, workerId).stream().findFirst();
    }

    /**
     * 锁定进程记录，使心跳对账、领取和重新注册在同一节点上串行。
     *
     * @param namespace 所属命名空间
     * @param app       所属应用
     * @param workerId  注册时的进程标识
     * @return 当前注册会话的心跳序号，未注册时为空
     */
    public Optional<Long> lockHeartbeatSequence(String namespace, String app, String workerId) {
        return jdbc.queryForList("SELECT heartbeat_seq FROM wind_job_worker" + KEY + " FOR UPDATE", Long.class,
                namespace, app, workerId).stream().findFirst();
    }

    /**
     * 在已锁定节点且确认序号未回退后，记录本批心跳并单调推进在线窗口。
     *
     * @param namespace 所属命名空间
     * @param app       所属应用
     * @param workerId  注册时的进程标识
     * @param sequence  已受理的心跳序号
     * @param now       心跳裁决时刻
     */
    public void heartbeat(String namespace, String app, String workerId, long sequence, Instant now) {
        jdbc.update("UPDATE wind_job_worker SET heartbeat_seq = ?, last_heartbeat_at = GREATEST(last_heartbeat_at, ?)" + KEY,
                sequence, now.toEpochMilli(), namespace, app, workerId);
    }

    public List<WorkerNode> active(String app, Instant since) {
        return active(ProtocolPreconditions.DEFAULT_NAMESPACE, app, since);
    }

    public List<WorkerNode> active(String namespace, String app, Instant since) {
        return jdbc.query("SELECT " + COLUMNS + " " + ACTIVE + " ORDER BY worker_id", mapper,
                namespace, app, since.toEpochMilli());
    }

    public Page<WorkerNode> list(String app, Instant since, int page, int size) {
        return list(ProtocolPreconditions.DEFAULT_NAMESPACE, app, since, page, size);
    }

    public Page<WorkerNode> list(String namespace, String app, Instant since, int page, int size) {
        return Page.select(jdbc, COLUMNS, ACTIVE, "worker_id", mapper, page, size,
                namespace, app, since.toEpochMilli());
    }

    public void remove(String app, String workerId) {
        remove(ProtocolPreconditions.DEFAULT_NAMESPACE, app, workerId);
    }

    public void remove(String namespace, String app, String workerId) {
        jdbc.update("DELETE FROM wind_job_worker" + KEY, namespace, app, workerId);
    }

    /**
     * 判断指定命名空间与应用下是否存在任意已注册节点（含离线节点）。
     *
     * @param namespace 所属命名空间
     * @param app       应用编码
     * @return 存在至少一条节点记录时返回 {@code true}
     */
    public boolean hasAny(String namespace, String app) {
        return !jdbc.queryForList("SELECT worker_id FROM wind_job_worker WHERE namespace = ? AND app_code = ? LIMIT 1",
                String.class, namespace, app).isEmpty();
    }

    /**
     * 按应用分组批量统计指定命名空间下的总记录数、在线节点数及在线总并发容量。
     *
     * @param namespace   所属命名空间
     * @param activeSince 判定节点在线的最早心跳时刻
     * @return 应用编码到节点容量统计的映射
     */
    public Map<String, WorkerStats> statsByNamespace(String namespace, Instant activeSince) {
        long cutoff = activeSince.toEpochMilli();
        Map<String, WorkerStats> result = new HashMap<>();
        jdbc.query("SELECT app_code, COUNT(*) AS total_rows,"
                        + " COALESCE(SUM(CASE WHEN last_heartbeat_at >= ? THEN 1 ELSE 0 END), 0) AS online_workers,"
                        + " COALESCE(SUM(CASE WHEN last_heartbeat_at >= ? THEN capacity ELSE 0 END), 0) AS total_capacity"
                        + " FROM wind_job_worker WHERE namespace = ? GROUP BY app_code",
                rs -> {
                    result.put(rs.getString("app_code"),
                            new WorkerStats(rs.getInt("total_rows"), rs.getInt("online_workers"), rs.getInt("total_capacity")));
                },
                cutoff, cutoff, namespace);
        return result;
    }

    /**
     * 清理指定命名空间与应用下已失联的离线节点记录，供空应用退役删除时一并收口残留进程声明。
     *
     * @param namespace   所属命名空间
     * @param app         应用编码
     * @param activeSince 在线窗口下界，仅删除早于此时间的离线记录
     * @return 实际删除的离线节点行数
     */
    public int removeOfflineByApp(String namespace, String app, Instant activeSince) {
        return jdbc.update("DELETE FROM wind_job_worker WHERE namespace = ? AND app_code = ? AND last_heartbeat_at < ?",
                namespace, app, activeSince.toEpochMilli());
    }

    public void deleteStale(Instant before) {
        jdbc.update("DELETE FROM wind_job_worker WHERE last_heartbeat_at < ?", before.toEpochMilli());
    }

    /**
     * 命名空间下单个应用的节点与并发容量统计快照。
     *
     * @param totalRows     已落库节点总行数（含离线）
     * @param onlineWorkers 在线节点数量
     * @param totalCapacity 在线节点总并发容量
     */
    public record WorkerStats(int totalRows, int onlineWorkers, int totalCapacity) {
        public static final WorkerStats EMPTY = new WorkerStats(0, 0, 0);
    }
}
