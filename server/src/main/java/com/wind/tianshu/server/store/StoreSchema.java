package com.wind.tianshu.server.store;

import org.jspecify.annotations.NullMarked;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.jdbc.support.JdbcUtils;
import org.springframework.jdbc.support.MetaDataAccessException;

import javax.sql.DataSource;
import java.sql.DatabaseMetaData;

/**
 * 按数据库类型初始化表结构。脚本使用 {@code IF NOT EXISTS}，重复执行是安全的。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public final class StoreSchema {

    private StoreSchema() {
    }

    /**
     * 创建缺失的表与索引，不修改已有数据。
     *
     * @param dataSource 调度数据库
     * @throws IllegalStateException 数据库类型尚未支持
     */
    public static void initialize(DataSource dataSource) {
        String product = databaseProduct(dataSource);
        if (!"H2".equals(product)) {
            throw new IllegalStateException("暂不支持的数据库：" + product);
        }
        new ResourceDatabasePopulator(new ClassPathResource("tianshu/schema-h2.sql")).execute(dataSource);
    }

    private static String databaseProduct(DataSource dataSource) {
        try {
            return JdbcUtils.extractDatabaseMetaData(dataSource, DatabaseMetaData::getDatabaseProductName);
        } catch (MetaDataAccessException e) {
            throw new IllegalStateException("无法读取数据库类型", e);
        }
    }
}
