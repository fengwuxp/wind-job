package com.wind.tianshu.server.store;

import com.wind.tianshu.server.domain.OperationAudit;
import org.jspecify.annotations.NullMarked;
import org.springframework.jdbc.core.JdbcOperations;

/**
 * 人工操作审计只追加。相同毫秒的记录按数据库分配的序号展示。
 */
@NullMarked
public final class AuditRepository {

    private static final String COLUMNS = "app_code, job_code, run_id, action_name, operator_name, reason, created_at";

    private final JdbcOperations jdbc;

    AuditRepository(JdbcOperations jdbc) {
        this.jdbc = jdbc;
    }

    public void append(OperationAudit audit) {
        jdbc.update("INSERT INTO tianshu_audit (" + COLUMNS + ") VALUES (?, ?, ?, ?, ?, ?, ?)",
                audit.appCode(), audit.jobCode(), audit.runId(), audit.action(), audit.operator(),
                audit.reason(), audit.createdAt().toEpochMilli());
    }

    public Page<OperationAudit> list(String app, int page, int size) {
        return Page.select(jdbc, COLUMNS, "FROM tianshu_audit WHERE app_code = ?", "audit_id DESC",
                (rs, row) -> new OperationAudit(rs.getString("app_code"), rs.getString("job_code"),
                        rs.getString("run_id"), rs.getString("action_name"), rs.getString("operator_name"),
                        rs.getString("reason"), Millis.read(rs, "created_at")), page, size, app);
    }
}
