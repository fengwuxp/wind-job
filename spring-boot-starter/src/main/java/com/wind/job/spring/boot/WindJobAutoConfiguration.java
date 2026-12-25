package com.wind.job.spring.boot;

import com.wind.job.client.HttpWindJobClient;
import com.wind.job.client.WindJobExecutionInterceptor;
import com.wind.job.client.WindJobLogCollector;
import com.wind.job.client.WindJobWorker;
import com.wind.job.core.WindJobHandler;
import com.wind.job.core.client.WindJobClient;
import com.wind.job.core.protocol.ProtocolPreconditions;
import com.wind.job.core.protocol.WindTransportAuthenticator;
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
 * 璇玑（Wind Job）Spring Boot 自动装配入口。
 *
 * <p>装配契约与生命周期顺序：
 * <ul>
 *   <li>配置 {@code wind.job.server-url} 后默认注册 {@link WindTransportAuthenticator}、{@link WindJobLogCollector} 与 {@link WindJobClient}，宿主自定义同类 Bean 优先；</li>
 *   <li>未显式配置 {@code wind.job.namespace} 时，优先采用首个满足命名空间格式约束的 {@code spring.profiles.active}，无生效环境时回退至 {@code default}；</li>
 *   <li>容器中存在任一 {@link WindJobHandler}（含 {@code WindJob}、{@code WindCursorJobHandler}）Bean 时自动构建 {@link WindJobWorker}，
 *       并按 Spring 顺序织入所有 {@link WindJobExecutionInterceptor} Bean；</li>
 *   <li>通过 {@link SmartLifecycle} 最高阶段（{@link Integer#MAX_VALUE}）驱动 Worker 在所有业务依赖就绪后最后启动、在容器停机销毁数据源等基础设施前最先排空并主动归还未完成分片租约。</li>
 * </ul>
 */
@Slf4j
@NullMarked
@AutoConfiguration
@EnableConfigurationProperties(WindJobProperties.class)
@ConditionalOnProperty(prefix = "wind.job", name = "server-url")
public class WindJobAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    WindTransportAuthenticator windTransportAuthenticator(WindJobProperties properties) {
        String token = properties.getAuthToken();
        if (token == null) {
            return WindTransportAuthenticator.noop();
        }
        return WindTransportAuthenticator.bearerToken(token);
    }

    @Bean
    @ConditionalOnMissingBean
    WindJobLogCollector windJobLogCollector(WindJobProperties properties) {
        return properties.isLogCaptureEnabled()
                ? WindJobLogCollector.autoDetect()
                : WindJobLogCollector.noop();
    }

    @Bean
    @ConditionalOnMissingBean
    WindJobClient windJobClient(WindJobProperties properties, Environment environment,
                                WindTransportAuthenticator authenticator) {
        return new HttpWindJobClient(properties.getServerUrl(), resolveNamespace(properties, environment),
                appCode(properties, environment), authenticator, properties.getConnectionRotationInterval());
    }

    @Bean
    @ConditionalOnBean(WindJobHandler.class)
    @ConditionalOnMissingBean
    WindJobWorker windJobWorker(WindJobProperties properties, Environment environment,
                                WindTransportAuthenticator authenticator, WindJobLogCollector logCollector,
                                List<WindJobHandler> handlers,
                                ObjectProvider<WindJobExecutionInterceptor> interceptors) {
        WindJobWorker.Builder builder = WindJobWorker.builder(properties.getServerUrl(), appCode(properties, environment))
                .namespace(resolveNamespace(properties, environment))
                .authenticator(authenticator)
                .logCollector(logCollector)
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

    static String resolveNamespace(WindJobProperties properties, Environment environment) {
        String configured = properties.getNamespace();
        if (configured != null) {
            return ProtocolPreconditions.requireNamespace(configured.trim());
        }
        for (String profile : environment.getActiveProfiles()) {
            String candidate = profile.trim();
            if (ProtocolPreconditions.isValidNamespace(candidate)) {
                return candidate;
            }
        }
        return ProtocolPreconditions.DEFAULT_NAMESPACE;
    }

    private static String appCode(WindJobProperties properties, Environment environment) {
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
