package com.wind.tianshu.server.bootstrap;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

/**
 * 独立 Server 宿主的最小配置，不改变任务定义或 Worker 执行策略。
 *
 * @param dataDirectory 已初始化的专属持久数据目录
 * @param bindAddress 本机监听地址
 * @param port HTTP 端口；0 由操作系统分配，适用于嵌入宿主与测试
 * @param httpThreads HTTP 固定工作线程数，1 至 256；等待队列为线程数的四倍
 * @param shutdownTimeout 本地请求和扫描退出的等待预算，不是设备 I/O 的强制中断期限
 * @param logs 可选的独立日志归档配置；null 保持未启用，日志不进入调度库
 * @author wuxp
 * @since 2026-11-02
 */
@NullMarked
public record WindJobServerOptions(Path dataDirectory, String bindAddress, int port, int httpThreads, Duration shutdownTimeout,
                                   @Nullable LogOptions logs) {

    /** 保留旧宿主装配方式，默认不启用日志归档。 */
    public WindJobServerOptions(Path dataDirectory, String bindAddress, int port, int httpThreads, Duration shutdownTimeout) {
        this(dataDirectory, bindAddress, port, httpThreads, shutdownTimeout, null);
    }

    /** 日志副本的保留与空间预算；时间从原 Attempt 创建计算，不承诺业务日志无丢失。 */
    public record LogOptions(Path directory, Duration retention, long maxAttemptBytes, long maxTotalBytes) {
        public LogOptions {
            if (retention.isNegative() || retention.isZero()) {
                throw new IllegalArgumentException("日志保留时间必须为正数");
            }
            retention.toMillis();
            if (maxAttemptBytes < 4096 || maxTotalBytes < 2048 || maxTotalBytes - 2048 < maxAttemptBytes) {
                throw new IllegalArgumentException("单次日志预算至少4096字节，总量须另含2048字节归档元数据预算");
            }
        }
    }

    public WindJobServerOptions {
        if (bindAddress.isBlank() || port < 0 || port > 65535) {
            throw new IllegalArgumentException("监听地址或端口不合法");
        }
        if (httpThreads < 1 || httpThreads > 256) {
            throw new IllegalArgumentException("HTTP 线程数必须在 1 至 256 之间");
        }
        if (shutdownTimeout.isNegative() || shutdownTimeout.isZero()) {
            throw new IllegalArgumentException("关闭等待预算必须为正数");
        }
        shutdownTimeout.toNanos();
    }

    /**
     * 从进程环境读取配置；空值、无效数字和越界值明确拒绝，不静默采用默认配置。
     * 默认目录 ./data，地址 0.0.0.0，端口 8080，线程数 16，关闭等待 30 秒。
     *
     * @param environment 进程环境变量
     * @return 校验后的宿主配置
     */
    public static WindJobServerOptions fromEnvironment(Map<String, String> environment) {
        String directory = environment.getOrDefault("TIANSHU_DATA_DIR", "./data");
        if (directory.isBlank()) {
            throw new IllegalArgumentException("数据目录不能为空");
        }
        String enabled = environment.getOrDefault("TIANSHU_LOG_ENABLED", "false");
        if (!enabled.equals("true") && !enabled.equals("false")) {
            throw new IllegalArgumentException("TIANSHU_LOG_ENABLED 必须为true或false");
        }
        LogOptions logs = null;
        if (enabled.equals("true")) {
            String logDirectory = environment.getOrDefault("TIANSHU_LOG_DIR", Path.of(directory).resolve("logs").toString());
            if (logDirectory.isBlank()) {
                throw new IllegalArgumentException("日志目录不能为空");
            }
            // 保留预算是部署方的明确选择，未配置时拒绝启动，不从测试数据推导生产默认值。
            logs = new LogOptions(Path.of(logDirectory), Duration.ofDays(requiredLong(environment, "TIANSHU_LOG_RETENTION_DAYS")),
                    requiredLong(environment, "TIANSHU_LOG_MAX_ATTEMPT_BYTES"), requiredLong(environment, "TIANSHU_LOG_MAX_TOTAL_BYTES"));
        }
        return new WindJobServerOptions(Path.of(directory),
                environment.getOrDefault("TIANSHU_BIND_ADDRESS", "0.0.0.0"),
                Integer.parseInt(environment.getOrDefault("TIANSHU_PORT", "8080")),
                Integer.parseInt(environment.getOrDefault("TIANSHU_HTTP_THREADS", "16")),
                Duration.ofSeconds(Long.parseLong(environment.getOrDefault("TIANSHU_SHUTDOWN_SECONDS", "30"))), logs);
    }

    private static long requiredLong(Map<String, String> environment, String name) {
        String value = environment.get(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("启用日志必须显式配置 " + name);
        }
        return Long.parseLong(value);
    }
}
