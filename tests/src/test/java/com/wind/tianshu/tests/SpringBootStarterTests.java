package com.wind.tianshu.tests;

import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.core.WindJobHandler;
import com.wind.tianshu.core.client.WindJobClient;
import com.wind.tianshu.core.definition.WindJobDefinition;
import com.wind.tianshu.core.enums.JobRunStatus;
import com.wind.tianshu.core.protocol.WindTransportAuthenticator;
import com.wind.tianshu.tests.TestCluster.Handler;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.BeanCreationException;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import tools.jackson.databind.JsonNode;

import java.io.InputStream;
import java.net.URL;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SpringBootStarterTests {

    @Test
    void testStarterDiscoversNamedHandlerAndClosesWorkerWithContext() throws Exception {
        String sharedToken = UUID.randomUUID().toString();
        try (TestCluster cluster = new TestCluster(null, WindTransportAuthenticator.bearerToken(sharedToken))) {
            WindJobWorker worker;
            try (ConfigurableApplicationContext context = new SpringApplicationBuilder(DemoApplication.class)
                    .web(WebApplicationType.NONE)
                    .properties("wind.tianshu.server-url=" + cluster.url,
                            "wind.tianshu.worker-id=order-pod-01",
                            "wind.tianshu.auth-token=" + sharedToken,
                            "wind.tianshu.poll-wait=1s",
                            "wind.tianshu.connection-rotation-interval=2m",
                            "wind.tianshu.virtual-threads=false",
                            "spring.application.name=" + TestCluster.APP,
                            "spring.main.banner-mode=off")
                    .run()) {
                WindJobClient jobs = context.getBean(WindJobClient.class);
                worker = context.getBean(WindJobWorker.class);
                assertEquals("order-pod-01", worker.getWorkerId());
                assertTrue(jobs.findJob("dailyReport").isEmpty());
                jobs.saveJob(WindJobDefinition.builder("report", "dailyReport")
                        .manual().parameter("date", "2026-12-22").build());
                String run = jobs.triggerJob("report");
                assertEquals(JobRunStatus.SUCCEEDED, cluster.finished(run).status());
                assertEquals("2026-12-22", context.getBean(DemoApplication.class).lastParameter.get());
                assertEquals(Boolean.FALSE, context.getBean(DemoApplication.class).virtual.get());
            }
            assertThrows(IllegalStateException.class, worker::start);
        }
    }

    @Test
    void testCustomAuthenticatorTakesPrecedenceOverToken() throws Exception {
        try (TestCluster cluster = new TestCluster(null, CustomAuth.AUTH);
             ConfigurableApplicationContext context = new SpringApplicationBuilder(DemoApplication.class, CustomAuth.class)
                     .web(WebApplicationType.NONE)
                     .properties("wind.tianshu.server-url=" + cluster.url,
                             "wind.tianshu.auth-token=" + UUID.randomUUID(),
                             "spring.application.name=" + TestCluster.APP, "spring.main.banner-mode=off")
                     .run()) {
            assertFalse(context.getBean(WindJobWorker.class).getWorkerId().isBlank());
            assertTrue(context.getBean(WindJobClient.class).findJob("absent").isEmpty());
        }
    }

    @Test
    void testManagementOnlyRejectsBlankCredentialsAndInvalidRotation() {
        for (String invalid : Set.of("wind.tianshu.auth-token=", "wind.tianshu.connection-rotation-interval=0s")) {
            SpringApplicationBuilder starter = new SpringApplicationBuilder(ManagementOnly.class)
                    .web(WebApplicationType.NONE)
                    .properties("wind.tianshu.server-url=http://127.0.0.1:8080", invalid,
                            "spring.application.name=" + TestCluster.APP, "spring.main.banner-mode=off");
            BeanCreationException failure = assertThrows(BeanCreationException.class, () -> starter.run().close());
            assertTrue(failure.getMostSpecificCause() instanceof IllegalArgumentException);
        }
    }

    @Test
    void testSpringConfigurationMetadataCoversAllStarterProperties() throws Exception {
        Set<String> names = new HashSet<>();
        ClassLoader loader = getClass().getClassLoader();
        for (URL resource : Collections.list(loader.getResources("META-INF/spring-configuration-metadata.json"))) {
            try (InputStream input = resource.openStream()) {
                for (JsonNode prop : TestCluster.JSON.readTree(input).path("properties")) {
                    String name = prop.path("name").asString();
                    if (name.startsWith("wind.tianshu.")) {
                        assertTrue(names.add(name), name);
                    }
                }
            }
        }
        assertEquals(Set.of(
                "wind.tianshu.server-url",
                "wind.tianshu.app-code",
                "wind.tianshu.worker-id",
                "wind.tianshu.auth-token",
                "wind.tianshu.capacity",
                "wind.tianshu.virtual-threads",
                "wind.tianshu.heartbeat-interval",
                "wind.tianshu.poll-wait",
                "wind.tianshu.connection-rotation-interval",
                "wind.tianshu.shutdown-await-timeout"
        ), names);
    }

    @EnableAutoConfiguration
    static class ManagementOnly {
    }

    static class CustomAuth {

        static final WindTransportAuthenticator AUTH = WindTransportAuthenticator.bearerToken(UUID.randomUUID().toString());

        @Bean
        WindTransportAuthenticator authenticator() {
            return AUTH;
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class DemoApplication {

        final AtomicReference<String> lastParameter = new AtomicReference<>();
        final AtomicReference<Boolean> virtual = new AtomicReference<>();

        @Bean
        WindJobHandler reportHandler() {
            return new Handler("dailyReport", context -> {
                virtual.set(Thread.currentThread().isVirtual());
                lastParameter.set(context.requireParameter("date"));
            });
        }
    }
}
