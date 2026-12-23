package com.wind.tianshu.tests;

import com.wind.tianshu.WindJobHandler;
import com.wind.tianshu.server.TianshuServer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import tools.jackson.databind.JsonNode;

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Spring Boot 接入：只需配置 Server 地址与应用名，处理器 Bean 以 Bean 名称自动注册。
 */
class SpringBootStarterTests {

    /**
     * Spring 应用中的处理器 Bean 被自动注册并执行手动触发的任务。
     */
    @Test
    void testHandlerBeanIsRegisteredAndExecuted() throws Exception {
        TestCluster cluster = new TestCluster();
        try (TianshuServer server = cluster.startServer();
             ConfigurableApplicationContext context = new SpringApplicationBuilder(DemoApplication.class)
                     .web(WebApplicationType.NONE)
                     .properties("wind.tianshu.server-url=" + TestCluster.url(server),
                             "spring.application.name=" + TestCluster.APP)
                     .run()) {
            TestCluster.createJob(server, Map.of("name", "report", "handler", "dailyReport",
                    "jobParameter", "2026-12-22"));

            JsonNode detail = TestCluster.awaitRunFinished(server, TestCluster.trigger(server, "report"));

            assertEquals("SUCCEEDED", detail.at("/run/state").asString());
            assertEquals("2026-12-22", context.getBean(DemoApplication.class).lastParameter.get());
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class DemoApplication {

        final AtomicReference<String> lastParameter = new AtomicReference<>();

        @Bean
        WindJobHandler dailyReport() {
            return context -> lastParameter.set(context.jobParameter());
        }
    }
}
