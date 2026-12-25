package com.wind.job.server.store;

import com.wind.job.core.protocol.ProtocolPreconditions;
import com.wind.job.server.domain.OperationAudit;
import org.jspecify.annotations.NullMarked;
import org.springframework.jdbc.core.JdbcOperations;

import java.time.Instant;
import java.util.Collections;
import java.util.List;

/**
 * 人工操作追加审计，按命名空间与应用隔离并按数据库分配的序号倒序展示，超过留存期后允许分批删除。
 */
@NullMarked
public final class AuditRepository {

    private static final String COLUMNS = "namespace, app_code, job_code, run_id, action_name, operator_name, reason, created_at";

    private final JdbcOperations jdbc;

    AuditRepository(JdbcOperations jdbc) {
        this.jdbc = jdbc;
    }

    public void append(OperationAudit audit) {
        jdbc.update("INSERT INTO wind_job_audit (" + COLUMNS + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                audit.namespace(), audit.appCode(), audit.jobCode(), audit.runId(), audit.action(), audit.operator(),
                audit.reason(), audit.createdAt().toEpochMilli());
    }

    public Page<OperationAudit> list(String app, int page, int size) {
        return list(ProtocolPreconditions.DEFAULT_NAMESPACE, app, page, size);
    }

    public Page<OperationAudit> list(String namespace, String app, int page, int size) {
        return Page.select(jdbc, COLUMNS, "FROM wind_job_audit WHERE namespace = ? AND app_code = ?", "audit_id DESC",
                (rs, row) -> new OperationAudit(rs.getString("namespace"), rs.getString("app_code"),
                        rs.getString("job_code"), rs.getString("run_id"), rs.getString("action_name"),
                        rs.getString("operator_name"), rs.getString("reason"), Millis.read(rs, "created_at")),
                page, size, namespace, app);
    }

    /**
     * 在清理事务内按创建时间筛选过期记录，锁定一批并按主键删除，跳过其他事务已锁定的行。
     *
     * @param before 过期截止时刻（早于该时刻的记录可清理）
     * @param limit  单批最大删除行数
     * @return 实际删除的审计条数
     */
    public int deleteExpired(Instant before, int limit) {
        List<Long> ids = jdbc.queryForList("SELECT audit_id FROM wind_job_audit WHERE created_at < ?"
                + " LIMIT ? FOR UPDATE SKIP LOCKED", Long.class, before.toEpochMilli(), limit);
        if (ids.isEmpty()) {
            return 0;
        }
        String slots = String.join(",", Collections.nCopies(ids.size(), "?"));
        return jdbc.update("DELETE FROM wind_job_audit WHERE audit_id IN (" + slots + ")", ids.toArray());
    }
}
