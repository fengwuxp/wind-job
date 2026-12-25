package com.wind.job.server.store;

import org.jspecify.annotations.NullMarked;

/**
 * H2 的初始化脚本与毫秒时钟，无连接状态。
 */
@NullMarked
public final class H2SqlDialect implements JdbcSqlDialect {

    @Override
    public String schemaResource() {
        return "wind-job/schema-h2.sql";
    }

    @Override
    public String currentTimeMillisSql() {
        return "SELECT CAST(EXTRACT(EPOCH FROM CURRENT_TIMESTAMP(3)) * 1000 AS BIGINT)";
    }
}
