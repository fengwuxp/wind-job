package com.wind.job.spring.boot;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * 绑定 {@code wind.job} 前缀的客户端与内嵌 Worker 自动装配配置项。
 *
 * <p>仅当显式配置 {@code wind.job.server-url} 时触发 {@link WindJobAutoConfiguration}；
 * {@code namespace}、{@code app-code}、{@code auth-token} 与 {@code connection-rotation-interval}
 * 由自动装配的管理客户端（{@code WindJobClient}）与内嵌 {@code WindJobWorker} 共同消费。
 */
@NullMarked
@ConfigurationProperties(prefix = "wind.job")
public class WindJobProperties {

    /**
     * Server 地址，多个以逗号分隔。
     */
    private String serverUrl = "";

    /**
     * 所属命名空间（如 dev、sit、uat），未指定时优先读取首个合法的 spring.profiles.active，无匹配时回退至 default。
     */
    private @Nullable String namespace;

    /**
     * 应用编码，未指定时读取 spring.application.name。
     */
    private @Nullable String appCode;

    /**
     * 当前进程在命名空间与应用内的唯一 Worker 节点标识，未指定时启动自动生成随机 UUID。
     */
    private @Nullable String workerId;

    /**
     * 管理客户端与 Worker 共用的 Bearer 令牌。未提供鉴权 Bean 时生效，显式配置空白或不可传输字符会导致启动失败。
     */
    private @Nullable String authToken;

    /**
     * 每个 Worker 的最大并发分片数，默认 4。
     */
    private int capacity = 4;

    /**
     * 业务分片默认运行在虚拟线程上，关闭后使用固定平台线程池。
     */
    private boolean virtualThreads = true;

    /**
     * 是否启用分片尝试增量日志采集与上报（默认 true；关闭时自动注入 {@code WindJobLogCollector.noop()}）。
     */
    private boolean logCaptureEnabled = true;

    /**
     * 心跳间隔上限，省略时使用注册响应的建议间隔。
     */
    private @Nullable Duration heartbeatInterval;

    /**
     * 每次长轮询的最长等待时间，默认 30 秒。
     */
    private Duration pollWait = Duration.ofSeconds(30);

    /**
     * 管理客户端与 Worker 各自的 HTTP 连接池轮换周期。必须为正，默认 3 分钟。
     */
    private Duration connectionRotationInterval = Duration.ofMinutes(3);

    /**
     * 停机排空上限，默认 30 秒，零表示立即请求停止。
     */
    private Duration shutdownAwaitTimeout = Duration.ofSeconds(30);

    public String getServerUrl() {
        return serverUrl;
    }

    public void setServerUrl(String serverUrl) {
        this.serverUrl = serverUrl;
    }

    public @Nullable String getNamespace() {
        return namespace;
    }

    public void setNamespace(@Nullable String namespace) {
        this.namespace = namespace;
    }

    public @Nullable String getAppCode() {
        return appCode;
    }

    public void setAppCode(@Nullable String appCode) {
        this.appCode = appCode;
    }

    public @Nullable String getWorkerId() {
        return workerId;
    }

    public void setWorkerId(@Nullable String workerId) {
        this.workerId = workerId;
    }

    public @Nullable String getAuthToken() {
        return authToken;
    }

    public void setAuthToken(@Nullable String authToken) {
        this.authToken = authToken;
    }

    public int getCapacity() {
        return capacity;
    }

    public void setCapacity(int capacity) {
        this.capacity = capacity;
    }

    public boolean isVirtualThreads() {
        return virtualThreads;
    }

    public void setVirtualThreads(boolean virtualThreads) {
        this.virtualThreads = virtualThreads;
    }

    public boolean isLogCaptureEnabled() {
        return logCaptureEnabled;
    }

    public void setLogCaptureEnabled(boolean logCaptureEnabled) {
        this.logCaptureEnabled = logCaptureEnabled;
    }

    public @Nullable Duration getHeartbeatInterval() {
        return heartbeatInterval;
    }

    public void setHeartbeatInterval(@Nullable Duration heartbeatInterval) {
        this.heartbeatInterval = heartbeatInterval;
    }

    public Duration getPollWait() {
        return pollWait;
    }

    public void setPollWait(Duration pollWait) {
        this.pollWait = pollWait;
    }

    public Duration getConnectionRotationInterval() {
        return connectionRotationInterval;
    }

    public void setConnectionRotationInterval(Duration connectionRotationInterval) {
        this.connectionRotationInterval = connectionRotationInterval;
    }

    public Duration getShutdownAwaitTimeout() {
        return shutdownAwaitTimeout;
    }

    public void setShutdownAwaitTimeout(Duration shutdownAwaitTimeout) {
        this.shutdownAwaitTimeout = shutdownAwaitTimeout;
    }
}
