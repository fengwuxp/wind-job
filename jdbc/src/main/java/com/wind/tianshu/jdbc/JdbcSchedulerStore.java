package com.wind.tianshu.jdbc;

import com.wind.tianshu.spi.ScheduleCalculator;
import org.jspecify.annotations.NullMarked;
import tools.jackson.databind.json.JsonMapper;

import javax.sql.DataSource;

/**
 * 多 Server 共享关系存储的接入入口；调用方持有 DataSource 及其连接池。
 *
 * @author wuxp
 * @since 2026-11-10
 */
@NullMarked
public final class JdbcSchedulerStore extends AbstractJdbcSchedulerStore {

    private JdbcSchedulerStore(JdbcStoreDatabase database, JsonMapper mapper, ScheduleCalculator calculator) {
        super(database, mapper, calculator);
    }

    /**
     * 打开已显式初始化的共享存储，不创建、清理或自动迁移数据。
     *
     * @param dataSource 调度专用数据源，由调用方配置连接与网络超时并负责释放
     * @param mapper 配置及回执映射器，适配器使用独立配置副本
     * @param calculator 宿主提供的计划计算器
     * @return 可关闭的共享存储实例；关闭不接管 DataSource
     */
    public static JdbcSchedulerStore open(DataSource dataSource, JsonMapper mapper, ScheduleCalculator calculator) {
        return new JdbcSchedulerStore(new SharedJdbcDatabase(dataSource), mapper, calculator);
    }
}
