package com.wind.tianshu.spring.boot;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 天枢 Worker 配置，前缀 {@code wind.tianshu}。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
@ConfigurationProperties(prefix = "wind.tianshu")
public class WindTianshuProperties {

    /**
     * Server 地址，多个以逗号分隔；配置后才启动 Worker。
     */
    private @Nullable String serverUrl;

    /**
     * 应用名称，默认取 {@code spring.application.name}。
     */
    private @Nullable String app;

    /**
     * 最大并发执行数。
     */
    private int capacity = 4;

    public @Nullable String getServerUrl() {
        return serverUrl;
    }

    public void setServerUrl(@Nullable String serverUrl) {
        this.serverUrl = serverUrl;
    }

    public @Nullable String getApp() {
        return app;
    }

    public void setApp(@Nullable String app) {
        this.app = app;
    }

    public int getCapacity() {
        return capacity;
    }

    public void setCapacity(int capacity) {
        this.capacity = capacity;
    }
}
