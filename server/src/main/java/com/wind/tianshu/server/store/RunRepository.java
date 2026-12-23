package com.wind.tianshu.server.store;

import com.wind.tianshu.server.domain.JobKey;
import com.wind.tianshu.server.domain.Run;
import com.wind.tianshu.server.domain.enums.RunState;
import com.wind.tianshu.server.domain.enums.TriggerType;
import org.jspecify.annotations.NullMarked;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * 运行的持久化。
 * <p>
 * 改变运行或其分片终态的事务都先用 {@link #findForUpdate} 锁住运行行，
 * 保证分片终结与运行状态聚合串行进行；加锁顺序统一为先运行、后分片。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public final class RunRepository {

    private static final String COLUMNS = "run_id, app, job_name, trigger_type, trigger_key, scheduled_at, config,"
            + " state, cancel_requested, rerun_of, created_at, finished_at";

    private final JdbcTemplate jdbc;

    private final ConfigCodec codec;

    private final RowMapper<Run> mapper;

    public RunRepository(JdbcTemplate jdbc, ConfigCodec codec) {
        this.jdbc = jdbc;
        this.codec = codec;
        this.mapper = (rs, rowNum) -> new Run(rs.getString("run_id"),
                new JobKey(rs.getString("app"), rs.getString("job_name")),
                TriggerType.valueOf(rs.getString("trigger_type")), rs.getString("trigger_key"),
                Millis.read(rs, "scheduled_at"), codec.read(rs.getString("config")),
                RunState.valueOf(rs.getString("state")), rs.getBoolean("cancel_requested"), rs.getString("rerun_of"),
                Millis.read(rs, "created_at"), Millis.readNullable(rs, "finished_at"));
    }

    /**
     * @param run 新运行
     * @throws org.springframework.dao.DuplicateKeyException 同一任务的触发去重键已存在
     */
    public void insert(Run run) {
        jdbc.update("INSERT INTO tianshu_run (" + COLUMNS + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                run.runId(), run.jobKey().app(), run.jobKey().name(), run.trigger().name(), run.triggerKey(),
                run.scheduledTime().toEpochMilli(), codec.write(run.config()), run.state().name(),
                run.cancelRequested(), run.rerunOf(), run.createdAt().toEpochMilli(), Millis.of(run.finishedAt()));
    }

    public Optional<Run> find(String runId) {
        return jdbc.query("SELECT " + COLUMNS + " FROM tianshu_run WHERE run_id = ?", mapper, runId)
                .stream().findFirst();
    }

    /**
     * 读取并锁定运行行，直到当前事务结束。必须在事务内调用。
     *
     * @param runId 运行标识
     * @return 运行
     */
    public Optional<Run> findForUpdate(String runId) {
        return jdbc.query("SELECT " + COLUMNS + " FROM tianshu_run WHERE run_id = ? FOR UPDATE", mapper, runId)
                .stream().findFirst();
    }

    public Optional<Run> findByTriggerKey(JobKey key, String triggerKey) {
        return jdbc.query("SELECT " + COLUMNS + " FROM tianshu_run WHERE app = ? AND job_name = ? AND trigger_key = ?",
                mapper, key.app(), key.name(), triggerKey).stream().findFirst();
    }

    /**
     * 写入运行的状态、取消请求与结束时刻。
     *
     * @param run 更新后的运行
     */
    public void update(Run run) {
        jdbc.update("UPDATE tianshu_run SET state = ?, cancel_requested = ?, finished_at = ? WHERE run_id = ?",
                run.state().name(), run.cancelRequested(), Millis.of(run.finishedAt()), run.runId());
    }

    /**
     * @param key 任务身份
     * @return 是否存在运行中的运行
     */
    public boolean hasRunning(JobKey key) {
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM tianshu_run WHERE app = ? AND job_name = ?"
                + " AND state = 'RUNNING'", Integer.class, key.app(), key.name());
        return count != null && count > 0;
    }

    /**
     * @param key   任务身份
     * @param limit 最多返回条数
     * @return 最近创建的运行，新的在前
     */
    public List<Run> listByJob(JobKey key, int limit) {
        return jdbc.query("SELECT " + COLUMNS + " FROM tianshu_run WHERE app = ? AND job_name = ?"
                + " ORDER BY created_at DESC, run_id DESC LIMIT ?", mapper, key.app(), key.name(), limit);
    }

    /**
     * @param runIds 运行标识
     * @return 其中已请求取消的运行标识
     */
    public Set<String> findCancelRequested(Collection<String> runIds) {
        if (runIds.isEmpty()) {
            return Set.of();
        }
        String placeholders = String.join(", ", Collections.nCopies(runIds.size(), "?"));
        return new HashSet<>(jdbc.queryForList("SELECT run_id FROM tianshu_run WHERE cancel_requested = TRUE"
                + " AND run_id IN (" + placeholders + ")", String.class, runIds.toArray()));
    }
}
