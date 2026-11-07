package com.wind.tianshu.spring.boot;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Set;

/**
 * 应用内 Worker 配置；任务定义、计划及恢复策略仍由 Server 管理。
 * 只有启用且存在 HandlerBinding 时才装配运行资源，此时地址、应用与时间参数须有效。
 *
 * @param enabled 是否启用自动装配，默认 true
 * @param serverUri Server 根地址，仅支持 HTTP/HTTPS 和空路径或根路径
 * @param application 应用声明；未提供时使用 spring.application.name，不代表认证身份
 * @param capacity 本实例最多同时占用的分片数，1 至 128，默认 4
 * @param requestTimeout 单次 HTTP 请求超时，默认 5 秒
 * @param pollInterval 空闲领取间隔，默认 1 秒
 * @param renewInterval 执行续租间隔，默认 5 秒
 * @param safetyMargin 本地授权安全余量，默认 1 秒，可为零
 * @param statusInterval 实例观察上报间隔，默认 10 秒
 * @param shutdownGrace 回报与同步停止等待宽限，默认 20 秒，不是强制停止业务的期限
 * @param logs 可选的业务日志采集；默认关闭，不改变应用原有日志输出
 * @author wuxp
 * @since 2026-11-02
 */
@NullMarked
@ConfigurationProperties("wind.tianshu")
public record WindTianshuProperties(@DefaultValue("true") boolean enabled, @Nullable URI serverUri, @Nullable String application,
                                    @DefaultValue("4") int capacity, @DefaultValue("5s") Duration requestTimeout,
                                    @DefaultValue("1s") Duration pollInterval, @DefaultValue("5s") Duration renewInterval,
                                    @DefaultValue("1s") Duration safetyMargin, @DefaultValue("10s") Duration statusInterval,
                                    @DefaultValue("20s") Duration shutdownGrace, @DefaultValue Logs logs) {

    /** 保留旧装配构造器；已有应用不自动开启日志采集。 */
    public WindTianshuProperties(boolean enabled, @Nullable URI serverUri, @Nullable String application, int capacity,
                                 Duration requestTimeout, Duration pollInterval, Duration renewInterval, Duration safetyMargin,
                                 Duration statusInterval, Duration shutdownGrace) {
        this(enabled, serverUri, application, capacity, requestTimeout, pollInterval, renewInterval, safetyMargin,
                statusInterval, shutdownGrace, new Logs(false, "INFO", List.of("ROOT")));
    }

    /** Spring 属性绑定使用完整构造器，旧 Java 构造器仅提供兼容默认值。 */
    @ConstructorBinding
    public WindTianshuProperties {
    }

    /**
     * @param enabled 显式开启时要求 Logback 及具名 windTianshuLogSanitizer 脱敏器
     * @param minimumLevel 最低采集级别，默认 INFO；不启用宿主本来禁用的日志级别
     * @param loggerNames 采集挂接点，默认 ROOT；非 additive logger 须显式列入
     */
    public record Logs(@DefaultValue("false") boolean enabled, @DefaultValue("INFO") String minimumLevel,
                       @DefaultValue("ROOT") List<String> loggerNames) {
        public Logs {
            loggerNames = List.copyOf(loggerNames);
            if (enabled) {
                if (!Set.of("TRACE", "DEBUG", "INFO", "WARN", "ERROR").contains(minimumLevel)) {
                    throw new IllegalArgumentException("日志采集级别不合法");
                }
                if (loggerNames.isEmpty() || loggerNames.stream().anyMatch(String::isBlank)) {
                    throw new IllegalArgumentException("日志 logger 范围不合法");
                }
            }
        }
    }
}
