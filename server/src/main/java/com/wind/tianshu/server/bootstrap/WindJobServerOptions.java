package com.wind.tianshu.server.bootstrap;

import org.jspecify.annotations.NullMarked;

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
 * @author wuxp
 * @since 2026-11-02
 */
@NullMarked
public record WindJobServerOptions(Path dataDirectory, String bindAddress, int port, int httpThreads, Duration shutdownTimeout) {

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
        return new WindJobServerOptions(Path.of(directory),
                environment.getOrDefault("TIANSHU_BIND_ADDRESS", "0.0.0.0"),
                Integer.parseInt(environment.getOrDefault("TIANSHU_PORT", "8080")),
                Integer.parseInt(environment.getOrDefault("TIANSHU_HTTP_THREADS", "16")),
                Duration.ofSeconds(Long.parseLong(environment.getOrDefault("TIANSHU_SHUTDOWN_SECONDS", "30"))));
    }
}
