package com.wind.tianshu.jdbc;

import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.JobRunRerun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.WorkItemResolution;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.List;

import static com.wind.tianshu.jdbc.JdbcStoreDatabase.firstOrNull;
import static com.wind.tianshu.jdbc.JdbcValueCodec.identity;

/**
 * 持久化原请求回执，提供重放查询、治理序号和历史分页。分配序号和写入回执必须与业务变更共用同一加锁事务。
 *
 * @author wuxp
 * @since 2026-12-21
 */
@NullMarked
final class JdbcRequestReceiptRepository {

    private final JdbcTemplate jdbc;

    private final JdbcValueCodec codec;

    JdbcRequestReceiptRepository(JdbcTemplate jdbc, JdbcValueCodec codec) {
        this.jdbc = jdbc;
        this.codec = codec;
    }

    <T> @Nullable T find(String operation, String key, Class<T> type) {
        return firstOrNull(jdbc.query("SELECT receipt FROM t_tianshu_request WHERE operation=? AND request_key=?",
                (rs, row) -> codec.read(rs.getString(1), type), operation, identity(key, 2048)));
    }

    void insert(String operation, String key, String target, long version, Object value) {
        jdbc.update("INSERT INTO t_tianshu_request(operation,request_key,target_key,result_version,receipt) VALUES(?,?,?,?,?)",
                operation, identity(key, 2048), identity(target, 1024), version, codec.write(value));
    }

    long nextControlSequence(String operation, String target) {
        long previous = jdbc.queryForObject(
                "SELECT COALESCE(MAX(result_version), 0) FROM t_tianshu_request WHERE operation=? AND target_key=?",
                Long.class, operation, identity(target, 1024));
        return Math.addExact(previous, 1L);
    }

    <T> List<T> history(String operation, String target, long afterVersion, int limit, Class<T> type) {
        if (afterVersion < 0 || limit <= 0) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "历史分页参数不合法");
        }
        return List.copyOf(jdbc.query("SELECT receipt FROM t_tianshu_request WHERE operation=? AND target_key=? AND result_version>? ORDER BY result_version LIMIT ?",
                (rs, row) -> codec.read(rs.getString(1), type), operation, identity(target, 1024), afterVersion, limit));
    }

    @Nullable JobRunRerun findRunRerun(String runId) {
        return jdbc.query("SELECT receipt FROM t_tianshu_request WHERE operation='rerun' AND target_key=? ORDER BY result_version LIMIT 1",
                (rs, row) -> codec.read(rs.getString(1), JobRunRerun.class), identity(runId)).stream().findFirst().orElse(null);
    }

    List<WorkItemResolution> recentResolutions(JobWorkItem work) {
        if (work.state() != JobWorkItemState.UNKNOWN) {
            return List.of();
        }
        return List.copyOf(jdbc.query("SELECT receipt FROM t_tianshu_request WHERE operation='resolution' AND target_key=? ORDER BY result_version DESC LIMIT 2",
                (rs, row) -> codec.read(rs.getString(1), WorkItemResolution.class), identity(work.workItemId(), 1024)));
    }
}
