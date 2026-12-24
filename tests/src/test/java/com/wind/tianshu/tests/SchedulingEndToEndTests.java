package com.wind.tianshu.tests;

import com.wind.tianshu.core.client.WindJobView;
import com.wind.tianshu.core.definition.WindJobDefinition;
import com.wind.tianshu.core.enums.JobRunStatus;
import com.wind.tianshu.core.enums.MisfirePolicy;
import com.wind.tianshu.core.enums.OverlapPolicy;
import com.wind.tianshu.core.protocol.ShardExecutionTask;
import com.wind.tianshu.server.TianshuServerApplication;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * 仅替换权威时钟。用服务端已经推进的计划游标同步断言，不按固定休眠猜测扫描时机。
 */
class SchedulingEndToEndTests {

    private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void testConcurrentScannersApplySkipAllowAndBufferOneAndFlushOnLastCompletion() throws Exception {
        AtomicReference<Instant> clock = new AtomicReference<>(START);
        try (TestCluster cluster = new TestCluster(clock::get);
             TianshuServerApplication replica = TianshuServerApplication.start(cluster.options, clock::get)) {
            for (OverlapPolicy overlap : OverlapPolicy.values()) {
                cluster.jobs.saveJob(WindJobDefinition.builder(overlap.name()).fixedRate(Duration.ofMinutes(1))
                        .overlap(overlap).sharding(2).build());
            }

            for (int minute = 1; minute <= 3; minute++) {
                Instant due = START.plusSeconds(minute * 60L);
                clock.set(due);
                for (OverlapPolicy policy : OverlapPolicy.values()) {
                    awaitSchedule(cluster, policy.name(), due.plusSeconds(60));
                }
            }

            assertEquals(1, cluster.data("/runs?jobCode=SKIP").path("total").asInt());
            assertEquals(3, cluster.data("/runs?jobCode=ALLOW").path("total").asInt());
            assertEquals(1, cluster.data("/runs?jobCode=BUFFER_ONE").path("total").asInt());
            WindJobView buffered = cluster.jobs.findJob("BUFFER_ONE").orElseThrow();
            assertEquals(clock.get(), buffered.bufferedTriggerAt());
            assertEquals(1, buffered.version());

            cluster.register("worker", "BUFFER_ONE");
            List<ShardExecutionTask> original = cluster.poll("http://127.0.0.1:" + replica.getPort(), "worker");
            assertEquals(2, original.size());
            cluster.complete("worker", original.getFirst().attemptId(), 204);
            assertEquals(1, cluster.data("/runs?jobCode=BUFFER_ONE").path("total").asInt());
            cluster.complete("worker", original.getLast().attemptId(), 204);
            assertEquals(2, cluster.data("/runs?jobCode=BUFFER_ONE").path("total").asInt());
            assertNull(cluster.jobs.findJob("BUFFER_ONE").orElseThrow().bufferedTriggerAt());
            assertEquals(JobRunStatus.SUCCEEDED, cluster.finished(original.getFirst().attemptId().runId()).status());
            assertEquals(clock.get(), cluster.poll(cluster.url, "worker").getFirst().scheduledAt());
        }
    }

    @Test
    void testCronMisfireCollapsesMissedDaysOrSkipsLateSlot() throws Exception {
        AtomicReference<Instant> clock = new AtomicReference<>(START);
        try (TestCluster cluster = new TestCluster(clock::get)) {
            for (MisfirePolicy policy : MisfirePolicy.values()) {
                cluster.jobs.saveJob(WindJobDefinition.builder(policy.name()).cron("0 0 2 * * ?", ZoneOffset.UTC)
                        .misfire(policy).build());
            }
            Instant latest = Instant.parse("2026-06-05T02:00:00Z");
            clock.set(latest.plusSeconds(3600));
            for (MisfirePolicy policy : MisfirePolicy.values()) {
                awaitSchedule(cluster, policy.name(), latest.plus(Duration.ofDays(1)));
            }

            assertEquals(0, cluster.data("/runs?jobCode=SKIP").path("total").asInt());
            JsonNode runs = cluster.data("/runs?jobCode=FIRE_ONCE");
            assertEquals(1, runs.path("total").asInt());
            assertEquals("SCHEDULED", runs.at("/items/0/triggerType").asString());
            assertEquals(latest, Instant.parse(runs.at("/items/0/scheduledAt").asString()));
        }
    }

    @Test
    void testFixedDelayAdvancesFromActualCompletion() throws Exception {
        AtomicReference<Instant> clock = new AtomicReference<>(START);
        try (TestCluster cluster = new TestCluster(clock::get)) {
            cluster.jobs.saveJob(WindJobDefinition.builder("outbox").fixedDelay(Duration.ofSeconds(20)).build());
            assertEquals(START.plusSeconds(20), cluster.jobs.findJob("outbox").orElseThrow().nextTriggerAt());
            clock.set(START.plusSeconds(20));
            TestCluster.await("延迟作业第一次到期", () -> cluster.data("/runs").path("total").asInt() == 1);
            assertNull(cluster.jobs.findJob("outbox").orElseThrow().nextTriggerAt());

            clock.set(START.plusSeconds(75));
            cluster.register("writer", "outbox");
            ShardExecutionTask task = cluster.poll(cluster.url, "writer").getFirst();
            assertEquals(START.plusSeconds(20), task.scheduledAt());
            cluster.complete("writer", task.attemptId(), 204);
            Instant next = START.plusSeconds(95);
            assertEquals(next, cluster.jobs.findJob("outbox").orElseThrow().nextTriggerAt());
            assertEquals(1, cluster.data("/runs").path("total").asInt());
            clock.set(next);
            TestCluster.await("完成后满一个延迟周期", () -> cluster.data("/runs").path("total").asInt() == 2);
            assertNull(cluster.jobs.findJob("outbox").orElseThrow().nextTriggerAt());
        }
    }

    private static void awaitSchedule(TestCluster cluster, String job, Instant next) throws Exception {
        TestCluster.await("推进 " + job, () -> next.equals(cluster.jobs.findJob(job).orElseThrow().nextTriggerAt()));
    }
}
