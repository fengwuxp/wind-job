package com.wind.tianshu.server.bootstrap;

import org.jspecify.annotations.NullMarked;

import javax.sql.DataSource;
import java.util.Map;

/**
 * 为独立 Server 提供调度专用 DataSource 的外围组合端口；驱动、连接池、凭据和网络超时由部署方负责。
 * Server 只在 shared 模式调用该端口，不把 DataSource 或数据库类型带入 core 和 HTTP 契约。
 * 实现类提供公开无参构造器；open 失败时自行回收已创建的部分资源，不输出环境中的凭据。
 *
 * @author wuxp
 * @since 2026-11-11
 */
@NullMarked
public interface WindJobDataSourceProvider {

    /**
     * 按进程环境打开一个调度专用 DataSource；返回的数据源由本 provider 负责关闭。
     * init 使用新 autoCommit 连接且执行 DDL，serve 只检查并使用已有格式；生产需配置有界连接获取与网络等待。
     *
     * @param environment 进程环境声明，provider 自行读取需要的配置
     * @return 已打开的数据源
     * @throws Exception 驱动、连接池或配置不可用
     */
    DataSource open(Map<String, String> environment) throws Exception;

    /**
     * 释放 {@link #open(Map)} 返回的数据源及其连接资源；Server 在 Host 尚未启动或已实际退出后调用。
     * 关闭应可重复收敛，失败时保留可诊断原因；不能把调用返回等同于尚在运行的业务已退出。
     *
     * @param dataSource 本 provider 打开的数据源
     * @throws Exception 资源关闭失败
     */
    void close(DataSource dataSource) throws Exception;
}
