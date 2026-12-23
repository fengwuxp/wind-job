package com.wind.tianshu.spring.boot;

import com.wind.tianshu.WindJobHandler;
import com.wind.tianshu.client.WindJobWorker;
import org.jspecify.annotations.NullMarked;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;

import java.util.Map;
import java.util.Objects;

/**
 * 配置了 {@code wind.tianshu.server-url} 时装配 Worker：每个 {@link WindJobHandler} Bean 以 Bean 名称注册为处理器。
 * Worker 在应用上下文就绪后开始领取，在关闭时先于业务 Bean 优雅停止。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
@AutoConfiguration
@EnableConfigurationProperties(WindTianshuProperties.class)
@ConditionalOnProperty(prefix = "wind.tianshu", name = "server-url")
public class WindTianshuAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public WindJobWorker windJobWorker(WindTianshuProperties properties, Environment environment,
                                       Map<String, WindJobHandler> handlers) {
        String app = properties.getApp() != null ? properties.getApp()
                : environment.getProperty("spring.application.name");
        if (app == null) {
            throw new IllegalStateException("请配置 wind.tianshu.app 或 spring.application.name");
        }
        WindJobWorker.Builder builder = WindJobWorker.builder(Objects.requireNonNull(properties.getServerUrl()), app)
                .capacity(properties.getCapacity());
        handlers.forEach(builder::handler);
        return builder.build();
    }

    @Bean
    public SmartLifecycle windJobWorkerLifecycle(WindJobWorker worker) {
        return new WorkerLifecycle(worker);
    }

    /**
     * 让 Worker 跟随 Spring 生命周期：最后启动、最先停止，停止期间业务依赖仍然可用。
     */
    private static final class WorkerLifecycle implements SmartLifecycle {

        private final WindJobWorker worker;

        private volatile boolean running;

        private WorkerLifecycle(WindJobWorker worker) {
            this.worker = worker;
        }

        @Override
        public void start() {
            worker.start();
            running = true;
        }

        @Override
        public void stop() {
            worker.close();
            running = false;
        }

        @Override
        public boolean isRunning() {
            return running;
        }

        @Override
        public int getPhase() {
            return Integer.MAX_VALUE;
        }
    }
}
