package com.wind.tianshu.spring.boot;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * 绑定 {@code wind.tianshu} 下的接入配置。仅配置服务地址后装配，处理器由 Spring 容器提供。
 */
@NullMarked
@ConfigurationProperties(prefix = "wind.tianshu")
public class WindTianshuProperties {

    /**
     * Server 地址，多个以逗号分隔。
     */
    private String serverUrl = "";

    /**
     * 应用编码，未指定时读取 spring.application.name。
     */
    private @Nullable String appCode;

    /**
     * 每个 Worker 的最大并发分片数，默认 4。
     */
    private int capacity = 4;

    /**
     * 业务分片默认运行在虚拟线程上，关闭后使用固定平台线程池。
     */
    private boolean virtualThreads = true;

    /**
     * 心跳间隔上限，省略时使用注册响应的建议间隔。
     */
    private @Nullable Duration heartbeatInterval;

    /**
     * 每次长轮询的最长等待时间，默认 30 秒。
     */
    private Duration pollWait = Duration.ofSeconds(30);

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

    public @Nullable String getAppCode() {
        return appCode;
    }

    public void setAppCode(@Nullable String appCode) {
        this.appCode = appCode;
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

    public Duration getShutdownAwaitTimeout() {
        return shutdownAwaitTimeout;
    }

    public void setShutdownAwaitTimeout(Duration shutdownAwaitTimeout) {
        this.shutdownAwaitTimeout = shutdownAwaitTimeout;
    }
}
