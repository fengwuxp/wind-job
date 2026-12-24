package com.wind.tianshu.spring.boot;

import com.wind.tianshu.client.HttpWindJobClient;
import com.wind.tianshu.client.WindJobExecutionInterceptor;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.core.WindJobHandler;
import com.wind.tianshu.core.client.WindJobClient;
import com.wind.tianshu.core.protocol.WindTransportAuthenticator;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.NullMarked;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;

import java.time.Duration;
import java.util.List;
import java.util.Set;

/**
 * 配置 Server 地址时提供管理客户端，有处理器时再启动 Worker。
 * 业务 Bean 以处理器声明的名称登记，用户提供的同类组件优先。
 */
@Slf4j
@NullMarked
@AutoConfiguration
@EnableConfigurationProperties(WindTianshuProperties.class)
@ConditionalOnProperty(prefix = "wind.tianshu", name = "server-url")
public class WindTianshuAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    WindTransportAuthenticator windTransportAuthenticator(WindTianshuProperties properties) {
        String token = properties.getAuthToken();
        if (token == null) {
            return WindTransportAuthenticator.noop();
        }
        return WindTransportAuthenticator.bearerToken(token);
    }

    @Bean
    @ConditionalOnMissingBean
    WindJobClient windJobClient(WindTianshuProperties properties, Environment environment,
                                WindTransportAuthenticator authenticator) {
        return new HttpWindJobClient(properties.getServerUrl(), appCode(properties, environment), authenticator,
                properties.getConnectionRotationInterval());
    }

    @Bean
    @ConditionalOnBean(WindJobHandler.class)
    @ConditionalOnMissingBean
    WindJobWorker windJobWorker(WindTianshuProperties properties, Environment environment,
                                WindTransportAuthenticator authenticator, List<WindJobHandler> handlers,
                                ObjectProvider<WindJobExecutionInterceptor> interceptors) {
        WindJobWorker.Builder builder = WindJobWorker.builder(properties.getServerUrl(), appCode(properties, environment))
                .authenticator(authenticator)
                .activeProfiles(Set.of(environment.getActiveProfiles()))
                .capacity(properties.getCapacity())
                .virtualThreads(properties.isVirtualThreads())
                .pollWait(properties.getPollWait())
                .connectionRotationInterval(properties.getConnectionRotationInterval())
                .shutdownAwaitTimeout(properties.getShutdownAwaitTimeout());
        String workerId = properties.getWorkerId();
        if (workerId != null && !workerId.isBlank()) {
            builder.workerId(workerId.trim());
        }
        Duration interval = properties.getHeartbeatInterval();
        if (interval != null) {
            builder.heartbeatInterval(interval);
        }
        handlers.forEach(builder::handler);
        interceptors.orderedStream().forEach(builder::interceptor);
        return builder.build();
    }

    @Bean
    @ConditionalOnBean(WindJobWorker.class)
    @ConditionalOnMissingBean(name = "windJobWorkerLifecycle")
    SmartLifecycle windJobWorkerLifecycle(WindJobWorker worker) {
        return new WorkerLifecycle(worker);
    }

    private static String appCode(WindTianshuProperties properties, Environment environment) {
        String configured = properties.getAppCode();
        if (configured != null && !configured.isBlank()) {
            return configured.trim();
        }
        return environment.getRequiredProperty("spring.application.name");
    }

    /**
     * 使用最高阶段，在业务依赖就绪后启动，在其销毁前完成租约归还。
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
