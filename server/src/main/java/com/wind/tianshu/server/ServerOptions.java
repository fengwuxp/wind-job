package com.wind.tianshu.server;

import com.wind.tianshu.server.service.SchedulerSettings;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.Map;

/**
 * 单个 Server 的启动参数。共享 MySQL 的多个副本应使用同一套调度设置。
 *
 * @param host         HTTP 绑定网卡地址；为空时生产固定端口监听全部网卡，随机端口默认绑定回环地址
 * @param port         HTTP 端口；0 表示随机端口
 * @param jdbcUrl      调度数据库地址，默认 H2 文件库 {@code ./data/tianshu}
 * @param jdbcUser     数据库用户
 * @param jdbcPassword 数据库密码
 * @param settings     调度运行参数
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record ServerOptions(@Nullable String host, int port, String jdbcUrl, @Nullable String jdbcUser,
                            @Nullable String jdbcPassword, SchedulerSettings settings) {

    public static final String DEFAULT_JDBC_URL = "jdbc:h2:file:./data/tianshu";

    public ServerOptions(int port, String jdbcUrl, @Nullable String jdbcUser, @Nullable String jdbcPassword,
                         SchedulerSettings settings) {
        this(null, port, jdbcUrl, jdbcUser, jdbcPassword, settings);
    }

    /**
     * 从环境变量读取：{@code TIANSHU_HOST}、{@code TIANSHU_PORT}（默认 8080）、{@code TIANSHU_JDBC_URL}、
     * {@code TIANSHU_JDBC_USER}、{@code TIANSHU_JDBC_PASSWORD}。
     *
     * @param env 环境变量
     * @return 启动参数
     */
    public static ServerOptions fromEnvironment(Map<String, String> env) {
        String host = env.get("TIANSHU_HOST");
        if (host != null && host.isBlank()) {
            host = null;
        }
        int port = Integer.parseInt(env.getOrDefault("TIANSHU_PORT", "8080"));
        return new ServerOptions(host, port, env.getOrDefault("TIANSHU_JDBC_URL", DEFAULT_JDBC_URL),
                env.get("TIANSHU_JDBC_USER"), env.get("TIANSHU_JDBC_PASSWORD"), SchedulerSettings.defaults());
    }
}
