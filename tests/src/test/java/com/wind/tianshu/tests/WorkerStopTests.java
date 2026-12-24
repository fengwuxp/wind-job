package com.wind.tianshu.tests;

import com.wind.tianshu.core.WindJobContext;
import com.wind.tianshu.core.WindJobHandler;
import com.wind.tianshu.core.definition.WindJobDefinition;
import com.wind.tianshu.core.enums.JobRunStatus;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.tests.TestCluster.Handler;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerStopTests {

    /**
     * 业务线程只阻塞休眠，由测试线程观察协作信号。容量为一，后续任务成功意味着唯一槽位已释放。
     */
    @Test
    void testCancellationInterruptsSleepingHandlerAfterGraceAndFreesSlot() throws Exception {
        try (TestCluster cluster = new TestCluster()) {
            AtomicReference<WindJobContext> running = new AtomicReference<>();
            CountDownLatch interrupted = new CountDownLatch(1);
            Handler sleeping = new Handler("sleep", context -> {
                running.set(context);
                try {
                    Thread.sleep(Duration.ofMinutes(1));
                } catch (InterruptedException stop) {
                    interrupted.countDown();
                    Thread.currentThread().interrupt();
                }
            });
            AtomicBoolean executed = new AtomicBoolean();
            cluster.start(cluster.worker("single").capacity(1).handler(sleeping)
                    .handler(new Handler("next", context -> executed.set(true))));
            cluster.jobs.saveJob(WindJobDefinition.builder("sleep").manual().build());
            cluster.jobs.saveJob(WindJobDefinition.builder("next").manual().build());
            String run = cluster.jobs.triggerJob("sleep");
            TestCluster.await("业务线程已开始", () -> running.get() != null);
            long requested = System.nanoTime();
            cluster.jobs.cancelRun(run, "中断阻塞任务");
            TestCluster.await("已请求协作停止", () -> running.get().isStopRequested());
            assertEquals(1, interrupted.getCount());
            assertTrue(interrupted.await(2, TimeUnit.SECONDS));
            assertTrue(System.nanoTime() - requested >= TestCluster.HEARTBEAT.toNanos());
            assertEquals(JobRunStatus.CANCELLED, cluster.finished(run).status());
            assertEquals(List.of("CANCELLED"), cluster.outcomes(run, 0));
            assertEquals(JobRunStatus.SUCCEEDED, cluster.finished(cluster.jobs.triggerJob("next")).status());
            assertTrue(executed.get());
        }
    }

    @Test
    void testDeadlineStopsHandlerAndConsumesFailureBudget() throws Exception {
        try (TestCluster cluster = new TestCluster()) {
            BlockingHandler handler = new BlockingHandler();
            cluster.start(cluster.worker("slow").handler(handler));
            cluster.jobs.saveJob(WindJobDefinition.builder(handler.getName()).manual()
                    .executionTimeout(Duration.ofMillis(350)).build());
            String run = cluster.jobs.triggerJob(handler.getName());

            assertTrue(handler.started.await(5, TimeUnit.SECONDS));
            assertEquals(JobRunStatus.FAILED, cluster.finished(run).status());
            assertTrue(handler.stopped.await(1, TimeUnit.SECONDS));
            assertEquals(List.of("TIMED_OUT"), cluster.outcomes(run, 0));
            assertEquals(1, cluster.shards(run).at("/0/failureCount").asInt());
        }
    }

    @Test
    void testUserCancellationReachesRunningHandlerWithoutChargingFailure() throws Exception {
        try (TestCluster cluster = new TestCluster()) {
            BlockingHandler handler = new BlockingHandler();
            cluster.start(cluster.worker("cancel").handler(handler));
            cluster.jobs.saveJob(WindJobDefinition.builder(handler.getName()).manual().build());
            String run = cluster.jobs.triggerJob(handler.getName());
            assertTrue(handler.started.await(5, TimeUnit.SECONDS));

            cluster.jobs.cancelRun(run, "用户终止");
            assertEquals(JobRunStatus.CANCELLED, cluster.finished(run).status());
            assertTrue(handler.stopped.await(1, TimeUnit.SECONDS));
            assertEquals(List.of("CANCELLED"), cluster.outcomes(run, 0));
            assertEquals(0, cluster.shards(run).at("/0/failureCount").asInt());
            assertEquals("用户终止", cluster.data("/audits").at("/items/0/reason").asString());
        }
    }

    /**
     * 冻结服务端时钟阻止租约自然过期，只有主动归还才能让第二个节点立即执行。
     */
    @Test
    void testGracefulShutdownTransfersImmediatelyWithoutConsumingRetryOrFailoverBudget() throws Exception {
        try (TestCluster cluster = new TestCluster(() -> Instant.EPOCH)) {
            BlockingHandler handler = new BlockingHandler();
            AtomicBoolean takenOver = new AtomicBoolean();
            String run;
            long shutdownAt;
            try (WindJobWorker first = cluster.worker("draining").capacity(1).handler(handler).build()) {
                first.start();
                cluster.jobs.saveJob(WindJobDefinition.builder(handler.getName()).manual().build());
                run = cluster.jobs.triggerJob(handler.getName());
                assertTrue(handler.started.await(5, TimeUnit.SECONDS));
                cluster.start(cluster.worker("ready").handler(new Handler(handler.getName(), item -> takenOver.set(true))));
                shutdownAt = System.nanoTime();
            }
            TestCluster.await("备用节点接手", takenOver::get);
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - shutdownAt);
            assertTrue(elapsedMillis < 1500, () -> "主动归还至接手耗时 " + elapsedMillis + " ms");
            assertTrue(handler.stopped.await(1, TimeUnit.SECONDS));
            assertEquals(JobRunStatus.SUCCEEDED, cluster.finished(run).status());
            assertEquals(List.of("WORKER_SHUTDOWN", "SUCCEEDED"), cluster.outcomes(run, 0));
            assertEquals(0, cluster.shards(run).at("/0/failureCount").asInt());
            assertEquals(0, cluster.shards(run).at("/0/failoverCount").asInt());
        }
    }

    private static final class BlockingHandler implements WindJobHandler {

        private final CountDownLatch started = new CountDownLatch(1);

        private final CountDownLatch stopped = new CountDownLatch(1);

        @Override
        public String getName() {
            return "long-job";
        }

        @Override
        public void execute(WindJobContext context) throws InterruptedException {
            started.countDown();
            try {
                while (!context.isStopRequested()) {
                    Thread.sleep(10);
                }
            } finally {
                if (context.isStopRequested()) {
                    stopped.countDown();
                }
            }
        }
    }
}
