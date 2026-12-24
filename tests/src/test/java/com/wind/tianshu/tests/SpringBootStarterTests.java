package com.wind.tianshu.tests;

import com.wind.tianshu.core.WindJobHandler;
import com.wind.tianshu.core.client.WindJobClient;
import com.wind.tianshu.core.definition.WindJobDefinition;
import com.wind.tianshu.core.enums.JobRunStatus;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.tests.TestCluster.Handler;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;

import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SpringBootStarterTests {

    @Test
    void testStarterDiscoversNamedHandlerAndClosesWorkerWithContext() throws Exception {
        try (TestCluster cluster = new TestCluster()) {
            WindJobWorker worker;
            try (ConfigurableApplicationContext context = new SpringApplicationBuilder(DemoApplication.class)
                    .web(WebApplicationType.NONE)
                    .properties("wind.tianshu.server-url=" + cluster.url, "wind.tianshu.poll-wait=1s",
                            "wind.tianshu.virtual-threads=false",
                            "spring.application.name=" + TestCluster.APP, "spring.main.banner-mode=off")
                    .run()) {
                WindJobClient jobs = context.getBean(WindJobClient.class);
                worker = context.getBean(WindJobWorker.class);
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
