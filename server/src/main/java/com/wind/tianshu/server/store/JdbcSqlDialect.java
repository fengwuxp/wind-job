package com.wind.tianshu.server.store;

import org.jspecify.annotations.NullMarked;

/**
 * 隔离建表和数据库时间表达式。调度读写使用两种数据库共用的 SQL。
 */
@NullMarked
public interface JdbcSqlDialect {

    /**
     * 定位可重复执行的建表脚本。
     *
     * @return 类路径下的资源名
     */
    String schemaResource();

    /**
     * 查询数据库当前时刻，避免将本地时间跨时区解释。
     *
     * @return 无参数、单行单列的 Unix 毫秒查询
     */
    String currentTimeMillisSql();
}
