package com.wind.tianshu.spring.boot;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.model.JobContext;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.NullMarked;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;

import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.UnaryOperator;

/**
 * 只装配本地声明的处理器及 Worker 生命周期，不启动 Server、不访问调度库、不创建或覆盖任务配置。
 * 无绑定或显式关闭时不创建通信资源；自行提供 Worker 或生命周期时由应用负责其资源管理。
 *
 * @author wuxp
 * @since 2026-11-02
 */
@Slf4j
@NullMarked
@AutoConfiguration
@ConditionalOnProperty(prefix = "wind.tianshu", name = "enabled", havingValue = "true", matchIfMissing = true)
@ConditionalOnBean(HandlerBinding.class)
@ConditionalOnMissingBean({WindJobWorker.class, WindTianshuWorkerLifecycle.class})
@EnableConfigurationProperties(WindTianshuProperties.class)
public class WindTianshuAutoConfiguration {

    /**
     * @param properties 本上下文绑定的配置
     * @param bindings 业务提供的本地处理器，不包含服务端任务定义
     * @param environment 仅用于读取应用声明的默认来源
     * @param failureObservers 可选的本地诊断出口；多候选遵从 Spring 选择规则，无法唯一选择时明确失败
     * @param logSanitizers 仅显式开启采集时读取具名脱敏器，不回退到任意同类型 Bean
     * @return 单次启动并拥有通信与 Worker 资源的生命周期
     */
    @Bean
    public WindTianshuWorkerLifecycle windTianshuWorkerLifecycle(WindTianshuProperties properties,
                                                                 List<HandlerBinding<?>> bindings, Environment environment,
                                                                 ObjectProvider<BiConsumer<JobContext, Throwable>> failureObservers,
                                                                 @Qualifier("windTianshuLogSanitizer") ObjectProvider<UnaryOperator<String>> logSanitizers) {
        String application = properties.application();
        if (application == null) {
            application = environment.getProperty("spring.application.name");
        }
        UnaryOperator<String> sanitizer = null;
        if (properties.logs().enabled()) {
            sanitizer = logSanitizers.getIfAvailable();
        }
        return new WindTianshuWorkerLifecycle(properties, application, bindings, failureObservers.getIfAvailable(), sanitizer);
    }
}
