package com.wind.tianshu.server.store;

import org.jspecify.annotations.NullMarked;

/**
 * MySQL 8 的初始化脚本与毫秒时钟，无连接状态。
 */
@NullMarked
public final class MySqlDialect implements JdbcSqlDialect {

    @Override
    public String schemaResource() {
        return "tianshu/schema-mysql.sql";
    }

    @Override
    public String currentTimeMillisSql() {
        return "SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000 AS SIGNED)";
    }
}
