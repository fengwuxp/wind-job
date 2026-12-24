package com.wind.tianshu.server;

import com.wind.tianshu.core.protocol.WindTransportAuthenticator;
import com.wind.tianshu.server.service.SchedulerSettings;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.net.URI;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.Map;

/**
 * 单个 Server 的启动参数。共享 MySQL 的多个副本应使用同一套调度设置与鉴权凭证。
 *
 * @param host          HTTP 绑定网卡地址；为空时生产固定端口监听全部网卡，随机端口默认绑定回环地址
 * @param port          HTTP 端口；0 表示随机端口
 * @param jdbcUrl       调度数据库地址，默认 H2 文件库 {@code ./data/tianshu}
 * @param jdbcUser      数据库用户
 * @param jdbcPassword  数据库密码
 * @param settings      调度运行参数
 * @param maxDbPoolSize 数据库连接池最大连接数，为空时沿用 HikariCP 默认值（10）
 * @param allowedOrigin 管理接口允许跨域访问的前端完整来源，为空时不开放跨域
 * @param authToken     共享 Bearer 令牌，仅 null 表示可信内网免鉴权，空字符串非法
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record ServerOptions(@Nullable String host, int port, String jdbcUrl, @Nullable String jdbcUser,
                            @Nullable String jdbcPassword, SchedulerSettings settings,
                            @Nullable Integer maxDbPoolSize, @Nullable String allowedOrigin,
                            @Nullable String authToken) {

    public static final String DEFAULT_JDBC_URL = "jdbc:h2:file:./data/tianshu";
    static final int REQUESTS_PER_CONNECTION = 16;

    public ServerOptions {
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("HTTP 端口 TIANSHU_PORT 必须在 0 到 65535 之间");
        }
        if (jdbcUrl.isBlank()) {
            throw new IllegalArgumentException("jdbcUrl 不能为空白");
        }
        if (maxDbPoolSize != null && (maxDbPoolSize < 1 || maxDbPoolSize > Integer.MAX_VALUE / REQUESTS_PER_CONNECTION)) {
            throw new IllegalArgumentException("TIANSHU_DB_POOL_SIZE 必须为正数，且 16 倍请求并发数不能超过整数上限");
        }
        if (allowedOrigin != null) {
            validateOrigin(allowedOrigin);
        }
        if (authToken != null) {
            WindTransportAuthenticator.bearerToken(authToken);
        }
    }

    public ServerOptions(int port, String jdbcUrl, @Nullable String jdbcUser, @Nullable String jdbcPassword,
                         SchedulerSettings settings) {
        this(null, port, jdbcUrl, jdbcUser, jdbcPassword, settings, null, null, null);
    }

    public ServerOptions(@Nullable String host, int port, String jdbcUrl, @Nullable String jdbcUser,
                         @Nullable String jdbcPassword, SchedulerSettings settings) {
        this(host, port, jdbcUrl, jdbcUser, jdbcPassword, settings, null, null, null);
    }

    /**
     * 根据是否配置 {@code authToken} 解析服务端默认传输鉴权实现。
     *
     * @return 配置了令牌时返回 Bearer 鉴权器，否则返回 {@link WindTransportAuthenticator#noop()}
     */
    public WindTransportAuthenticator authenticator() {
        if (authToken == null) {
            return WindTransportAuthenticator.noop();
        }
        return WindTransportAuthenticator.bearerToken(authToken);
    }

    /**
     * 诊断信息不包含数据库地址、账号、密码或访问令牌。
     */
    @Override
    public String toString() {
        return "ServerOptions[host=" + host + ", port=" + port + ", settings=" + settings
                + ", maxDbPoolSize=" + maxDbPoolSize + ", allowedOrigin=" + allowedOrigin
                + ", bearerEnabled=" + (authToken != null) + "]";
    }

    /**
     * 从环境变量读取监听、数据库、连接池、跨域、鉴权及核心调度周期配置。
     *
     * @param env 环境变量映射
     * @return 启动参数
     * @throws IllegalArgumentException 监听、连接池、跨域来源、令牌或调度参数非法
     */
    public static ServerOptions fromEnvironment(Map<String, String> env) {
        String host = trimToNull(env.get("TIANSHU_HOST"));
        int port = parseInt(env, "TIANSHU_PORT", 8080);
        String jdbcUrl = trimToNull(env.get("TIANSHU_JDBC_URL"));
        Integer poolSize = parseOptionalInt(env, "TIANSHU_DB_POOL_SIZE");
        String allowedOrigin = trimToNull(env.get("TIANSHU_ALLOWED_ORIGIN"));
        String authToken = env.get("TIANSHU_AUTH_TOKEN");

        SchedulerSettings defaults = SchedulerSettings.defaults();
        Duration lease = parseDuration(env, "TIANSHU_LEASE_DURATION", defaults.leaseDuration());
        Duration heartbeat = parseDuration(env, "TIANSHU_HEARTBEAT_INTERVAL", defaults.heartbeatInterval());
        Duration pollCheck = parseDuration(env, "TIANSHU_POLL_CHECK_INTERVAL", defaults.pollCheckInterval());
        Duration retention = parseRetention(env.get("TIANSHU_HISTORY_RETENTION"));
        SchedulerSettings settings = new SchedulerSettings(lease, heartbeat, defaults.misfireThreshold(),
                defaults.maxPollWait(), pollCheck, defaults.workerExpiry(), defaults.batchSize(),
                defaults.maxFailovers(), retention);

        return new ServerOptions(host, port, jdbcUrl == null ? DEFAULT_JDBC_URL : jdbcUrl,
                env.get("TIANSHU_JDBC_USER"), env.get("TIANSHU_JDBC_PASSWORD"), settings,
                poolSize, allowedOrigin, authToken);
    }

    private static void validateOrigin(String value) {
        URI origin = URI.create(value);
        boolean http = "http".equals(origin.getScheme()) || "https".equals(origin.getScheme());
        if (!http || origin.getHost() == null || origin.getPort() == 0 || origin.getPort() > 65535) {
            throw new IllegalArgumentException("TIANSHU_ALLOWED_ORIGIN 必须为 HTTP(S) 来源，例如 https://console.example");
        }
        String port = origin.getPort() < 0 ? "" : ":" + origin.getPort();
        String expected = origin.getScheme() + "://" + origin.getHost() + port;
        if (!expected.equals(value)) {
            throw new IllegalArgumentException("TIANSHU_ALLOWED_ORIGIN 仅允许协议、主机和端口");
        }
    }

    private static @Nullable String trimToNull(@Nullable String raw) {
        if (raw == null) {
            return null;
        }
        String trimmed = raw.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    private static int parseInt(Map<String, String> env, String key, int fallback) {
        Integer parsed = parseOptionalInt(env, key);
        return parsed == null ? fallback : parsed;
    }

    private static @Nullable Integer parseOptionalInt(Map<String, String> env, String key) {
        String value = trimToNull(env.get(key));
        if (value == null) {
            return null;
        }
        try {
            return Integer.valueOf(value);
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException("环境变量 " + key + " 必须为整数: " + value, ex);
        }
    }

    private static Duration parseDuration(Map<String, String> env, String key, Duration fallback) {
        String value = trimToNull(env.get(key));
        if (value == null) {
            return fallback;
        }
        Duration duration = parseDuration(key, value);
        if (duration.isZero()) {
            throw new IllegalArgumentException("环境变量 " + key + " 必须至少为 1 毫秒");
        }
        return duration;
    }

    private static Duration parseDuration(String key, String value) {
        try {
            Duration duration = Duration.parse(value);
            long millis = duration.toMillis();
            if (millis < 1 && !duration.isZero()) {
                throw new IllegalArgumentException("环境变量 " + key + " 必须至少为 1 毫秒");
            }
            return duration;
        } catch (DateTimeParseException ex) {
            throw new IllegalArgumentException("环境变量 " + key + " 必须为 ISO-8601 时长（如 PT30S）", ex);
        } catch (ArithmeticException ex) {
            throw new IllegalArgumentException("环境变量 " + key + " 超出毫秒范围", ex);
        }
    }

    private static @Nullable Duration parseRetention(@Nullable String raw) {
        String value = trimToNull(raw);
        if (value == null) {
            return SchedulerSettings.DEFAULT_HISTORY_RETENTION;
        }
        if ("0".equals(value) || "none".equalsIgnoreCase(value) || "off".equalsIgnoreCase(value)) {
            return null;
        }
        Duration parsed = parseDuration("TIANSHU_HISTORY_RETENTION", value);
        return parsed.isZero() ? null : parsed;
    }
}
