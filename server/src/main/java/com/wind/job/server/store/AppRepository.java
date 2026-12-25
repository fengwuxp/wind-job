package com.wind.job.server.store;

import com.wind.job.server.domain.JobApp;
import org.jspecify.annotations.NullMarked;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.RowMapper;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * 持久化命名空间下的应用治理元数据。自动发现仅在记录缺失时插入默认值，绝不覆盖人工维护的名称、负责人与说明。
 */
@NullMarked
public final class AppRepository {

    private static final String COLUMNS = "namespace, app_code, app_name, owner_name, description, created_at, updated_at";
    private static final String BY_KEY = " WHERE namespace = ? AND app_code = ?";

    private final JdbcOperations jdbc;
    private final RowMapper<JobApp> mapper;

    AppRepository(JdbcOperations jdbc) {
        this.jdbc = jdbc;
        this.mapper = (rs, row) -> new JobApp(
                rs.getString("namespace"),
                rs.getString("app_code"),
                rs.getString("app_name"),
                rs.getString("owner_name"),
                rs.getString("description"),
                Millis.read(rs, "created_at"),
                Millis.read(rs, "updated_at"));
    }

    /**
     * 幂等确保应用记录存在：已存在时仅做无锁读取返回，首次发现时插入默认记录并容忍并发重复键。
     *
     * @param namespace 所属命名空间
     * @param appCode   应用编码
     * @param now       发现时刻
     */
    public void ensurePresent(String namespace, String appCode, Instant now) {
        if (!jdbc.queryForList("SELECT app_code FROM wind_job_app" + BY_KEY, String.class, namespace, appCode).isEmpty()) {
            return;
        }
        JobApp discovered = JobApp.discovered(namespace, appCode, now);
        try {
            insert(discovered);
        } catch (DuplicateKeyException ignored) {
            // 并发首次注册同一应用时保留先落库的记录，不覆盖任何既有元数据。
        }
    }

    /**
     * 按命名空间与应用编码查询单条应用元数据。
     *
     * @param namespace 所属命名空间
     * @param appCode   应用编码
     * @param lock      是否加行锁至当前事务结束
     * @return 存在时返回应用元数据
     */
    public Optional<JobApp> find(String namespace, String appCode, boolean lock) {
        String sql = "SELECT " + COLUMNS + " FROM wind_job_app" + BY_KEY;
        if (lock) {
            sql += " FOR UPDATE";
        }
        return jdbc.query(sql, mapper, namespace, appCode).stream().findFirst();
    }

    /**
     * 查询指定命名空间下所有已落库的应用元数据，按应用编码升序返回。
     *
     * @param namespace 所属命名空间
     * @return 应用元数据列表
     */
    public List<JobApp> listByNamespace(String namespace) {
        return jdbc.query("SELECT " + COLUMNS + " FROM wind_job_app WHERE namespace = ? ORDER BY app_code",
                mapper, namespace);
    }

    /**
     * 插入全新的应用元数据记录。
     *
     * @param app 应用元数据
     */
    public void insert(JobApp app) {
        jdbc.update("INSERT INTO wind_job_app (" + COLUMNS + ") VALUES (?, ?, ?, ?, ?, ?, ?)",
                app.namespace(), app.appCode(), app.appName(), app.owner(), app.description(),
                app.createdAt().toEpochMilli(), app.updatedAt().toEpochMilli());
    }

    /**
     * 新增或替换应用展示名称、负责人与职责说明，并发冲突时由主键回退更新裁决。
     *
     * @param app 最新应用元数据
     */
    public void upsert(JobApp app) {
        String update = "UPDATE wind_job_app SET app_name = ?, owner_name = ?, description = ?, updated_at = ?" + BY_KEY;
        long updatedMillis = app.updatedAt().toEpochMilli();
        if (jdbc.update(update, app.appName(), app.owner(), app.description(), updatedMillis,
                app.namespace(), app.appCode()) == 1) {
            return;
        }
        try {
            insert(app);
        } catch (DuplicateKeyException race) {
            if (jdbc.update(update, app.appName(), app.owner(), app.description(), updatedMillis,
                    app.namespace(), app.appCode()) != 1) {
                throw race;
            }
        }
    }

    /**
     * 删除指定命名空间下的应用元数据记录。
     *
     * @param namespace 所属命名空间
     * @param appCode   应用编码
     * @return 实际删除了记录时返回 {@code true}
     */
    public boolean delete(String namespace, String appCode) {
        return jdbc.update("DELETE FROM wind_job_app" + BY_KEY, namespace, appCode) == 1;
    }
}
