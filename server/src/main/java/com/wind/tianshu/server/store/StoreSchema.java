package com.wind.tianshu.server.store;

import org.jspecify.annotations.NullMarked;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.jdbc.support.JdbcUtils;
import org.springframework.jdbc.support.MetaDataAccessException;

import javax.sql.DataSource;
import java.sql.DatabaseMetaData;

/**
 * 启动时根据 JDBC 元数据选择方言，仅创建缺失的表，不迁移旧结构。
 */
@NullMarked
public final class StoreSchema {

    private StoreSchema() {
        throw new AssertionError();
    }

    /**
     * 初始化当前数据源。重复执行保留已有运行和租约。
     *
     * @param dataSource 调度数据源
     * @return 与库匹配的方言，供权威时钟使用
     * @throws IllegalStateException 无法识别数据库
     */
    public static JdbcSqlDialect initialize(DataSource dataSource) {
        try {
            String product = JdbcUtils.extractDatabaseMetaData(dataSource, DatabaseMetaData::getDatabaseProductName);
            JdbcSqlDialect dialect = switch (product) {
                case "H2" -> new H2SqlDialect();
                case "MySQL" -> new MySqlDialect();
                default -> throw new IllegalStateException("不支持的调度数据库 " + product);
            };
            new ResourceDatabasePopulator(new ClassPathResource(dialect.schemaResource())).execute(dataSource);
            return dialect;
        } catch (MetaDataAccessException e) {
            throw new IllegalStateException("无法读取数据库类型", e);
        }
    }
}
