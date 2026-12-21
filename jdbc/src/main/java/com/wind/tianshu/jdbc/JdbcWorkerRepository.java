package com.wind.tianshu.jdbc;

import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.WorkerObservation;
import com.wind.tianshu.model.WorkerStatus;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.List;

import static com.wind.tianshu.jdbc.JdbcStoreDatabase.firstOrNull;
import static com.wind.tianshu.jdbc.JdbcValueCodec.identity;

/**
 * 处理器声明与实例观察。仅记录 Worker 报告和存储接收时间，实例阶段与序号由调用方在锁内复核。
 *
 * @author wuxp
 * @since 2026-12-21
 */
@NullMarked
final class JdbcWorkerRepository {

    private final JdbcStoreDatabase database;

    private final JdbcValueCodec codec;

    JdbcWorkerRepository(JdbcStoreDatabase database, JdbcValueCodec codec) {
        this.database = database;
        this.codec = codec;
    }

    @Nullable HandlerCapability findHandler(String app, String handler) {
        return firstOrNull(database.jdbc().query("SELECT capability FROM t_tianshu_handler WHERE application=? AND handler_key=?",
                (rs, row) -> codec.read(rs.getString(1), HandlerCapability.class), identity(app), identity(handler)));
    }

    void insertHandler(String app, String handler, HandlerCapability value) {
        identity(value.contractId());
        database.jdbc().update("INSERT INTO t_tianshu_handler(application,handler_key,capability) VALUES(?,?,?)", identity(app), identity(handler), codec.write(value));
    }

    @Nullable WorkerStatus findStatus(String app, String id) {
        return firstOrNull(database.jdbc().query("SELECT status FROM t_tianshu_worker WHERE application=? AND worker_id=?",
                (rs, row) -> codec.read(rs.getString(1), WorkerStatus.class), identity(app), identity(id, 512)));
    }

    void saveStatus(WorkerStatus value, Instant time, boolean exists) {
        value.handlerCapabilities().forEach((handler, capability) -> {
            identity(handler);
            identity(capability.contractId());
        });
        if (exists) {
            database.jdbc().update("UPDATE t_tianshu_worker SET status=?,observed_second=?,observed_nano=? WHERE application=? AND worker_id=?",
                    codec.write(value), time.getEpochSecond(), time.getNano(), identity(value.application()), identity(value.workerId(), 512));
        } else {
            database.jdbc().update("INSERT INTO t_tianshu_worker(status,observed_second,observed_nano,application,worker_id) VALUES(?,?,?,?,?)",
                    codec.write(value), time.getEpochSecond(), time.getNano(), identity(value.application()), identity(value.workerId(), 512));
        }
    }

    List<WorkerObservation> query(String application, @Nullable String afterWorkerId, int limit) {
        byte[] after = new byte[0];
        if (afterWorkerId != null) {
            after = identity(afterWorkerId, 512);
        }
        return List.copyOf(database.jdbc().query("SELECT status,observed_second,observed_nano FROM t_tianshu_worker WHERE application=? AND worker_id>? ORDER BY worker_id LIMIT ?",
                (rs, row) -> new WorkerObservation(codec.read(rs.getString(1), WorkerStatus.class),
                        Instant.ofEpochSecond(rs.getLong(2), rs.getInt(3)), database.now()), identity(application), after, limit));
    }
}
