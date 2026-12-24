package com.wind.tianshu.server.domain;

import com.wind.tianshu.core.WindJobShard;
import com.wind.tianshu.core.definition.WindJobDefinition;
import com.wind.tianshu.core.definition.WindJobDispatch.PlannedSlice;
import com.wind.tianshu.core.definition.WindJobRetryPolicy;
import com.wind.tianshu.core.enums.AttemptStatus;
import com.wind.tianshu.core.enums.JobRunStatus;
import com.wind.tianshu.core.enums.ShardStatus;
import com.wind.tianshu.core.enums.TriggerType;
import com.wind.tianshu.core.protocol.enums.AttemptDirective;
import com.wind.tianshu.server.spi.WindJobTriggerStrategy;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class JobTests {

    private static final Instant NOW = Instant.EPOCH;
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final WindJobRetryPolicy RETRY = WindJobRetryPolicy.of(1, Duration.ofSeconds(4), true);

    @Test
    void testDefinitionAndCompletionControlDelayCursor() {
        WindJobTriggerStrategy strategy = WindJobTriggerStrategy.withDefaults();
        WindJobDefinition definition = WindJobDefinition.builder("sync").fixedDelay(LEASE).build();
        JobKey key = new JobKey("orders", "sync");
        Job enabled = Job.configure(key, definition, 1, false, strategy, NOW);
        assertEquals(NOW.plus(LEASE), enabled.nextTriggerAt());
        Job waiting = Job.configure(key, definition, 2, true, strategy, NOW);
        assertNull(waiting.nextTriggerAt());
        assertEquals(NOW.plusSeconds(40), waiting.afterCompletion(strategy, NOW.plusSeconds(10)).nextTriggerAt());
        Job disabled = Job.configure(key, definition.withEnabled(false), 3, false, strategy, NOW);
        assertNull(disabled.nextTriggerAt());
        assertNull(disabled.afterCompletion(strategy, NOW));
    }

    @Test
    void testRunAggregatesOnlyOnceAndRetainsFirstTerminalTime() {
        WindJobDefinition definition = WindJobDefinition.builder("sync").manual().sharding(2).build();
        JobRun run = JobRun.start("orders", definition, TriggerType.MANUAL, "manual", NOW, NOW, null);
        assertThrows(IllegalArgumentException.class, () -> run.aggregate(Set.of(), NOW));
        assertSame(run, run.aggregate(Set.of(ShardStatus.PENDING, ShardStatus.FAILED), NOW));
        JobRun terminal = run.aggregate(Set.of(ShardStatus.CANCELLED, ShardStatus.FAILED), NOW);
        assertEquals(JobRunStatus.FAILED, terminal.status());
        assertSame(terminal, terminal.aggregate(Set.of(ShardStatus.SUCCEEDED), NOW.plus(LEASE)));
        assertSame(terminal, terminal.cancel(NOW.plus(LEASE)));
        assertEquals(NOW, terminal.completedAt());
    }

    @Test
    void testFirstStopReasonAndExpiredFenceWinAtTheBoundary() {
        ShardTask held = pending().claim("w", NOW, LEASE, Duration.ofSeconds(5));
        Instant timeout = NOW.plusSeconds(5);
        assertEquals(AttemptDirective.CONTINUE, held.evaluateDirective(timeout.minusMillis(1), null));
        assertEquals(AttemptDirective.TIMEOUT, held.evaluateDirective(timeout, null));
        assertEquals(AttemptDirective.CANCEL, held.evaluateDirective(timeout, timeout.minusMillis(1)));
        assertEquals(AttemptDirective.TIMEOUT, held.evaluateDirective(timeout.plusSeconds(2), timeout.plusSeconds(1)));
        assertEquals(AttemptDirective.FENCED, held.evaluateDirective(NOW.plus(LEASE), timeout));
    }

    @Test
    void testLostAndShutdownDoNotConsumeBusinessRetries() {
        ShardTask held = pending().claim("w", NOW, LEASE, null);
        ShardTask lost = held.settle(AttemptStatus.LOST, false, false, RETRY, 1, NOW);
        assertEquals(1, lost.failoverCount());
        assertEquals(0, lost.failureCount());
        ShardTask second = lost.claim("other", NOW, LEASE, null);
        assertEquals(2, second.attemptEpoch());
        assertEquals(ShardStatus.FAILED, second.settle(AttemptStatus.LOST, false, false, RETRY, 1, NOW).status());
        ShardTask returned = second.settle(AttemptStatus.WORKER_SHUTDOWN, false, false, RETRY, 1, NOW);
        assertEquals(ShardStatus.PENDING, returned.status());
        assertEquals(1, returned.failoverCount());
        assertEquals(0, returned.failureCount());
        ShardTask failed = returned.claim("next", NOW, LEASE, null)
                .settle(AttemptStatus.FAILED, true, false, RETRY, 1, NOW);
        assertEquals(1, failed.failureCount());
        assertEquals(NOW.plusSeconds(4), failed.availableAt());
        assertThrows(IllegalStateException.class, () -> failed.claim("early", NOW, LEASE, null));
        ShardTask retry = failed.claim("last", failed.availableAt(), LEASE, null);
        assertEquals(ShardStatus.FAILED, retry.settle(AttemptStatus.TIMED_OUT, true, false, RETRY, 1, NOW).status());
    }

    @Test
    void testBroadcastCannotChangeOwnerEvenOnShutdown() {
        ShardTask target = ShardTask.pending("broadcast", new PlannedSlice(WindJobShard.SINGLE, "east"), NOW);
        assertThrows(IllegalArgumentException.class, () -> target.claim("west", NOW, LEASE, null));
        ShardTask held = target.claim("east", NOW, LEASE, null);
        assertFalse(held.isUnconfirmedBefore(NOW.minusMillis(1)));
        for (AttemptStatus reason : List.of(AttemptStatus.WORKER_SHUTDOWN, AttemptStatus.LOST)) {
            ShardTask failed = held.settle(reason, false, false, RETRY, 3, NOW);
            assertEquals(ShardStatus.FAILED, failed.status());
            assertEquals(0, failed.failureCount());
            assertNull(failed.leaseOwner());
        }
    }

    @Test
    void testUtf8ByteLimitAcrossHeartbeatsRetainsCompleteLinesAndMarker() {
        String line = "中".repeat(20000);
        AttemptLogs logs = new AttemptLogs(List.of()).append(List.of(line));
        AttemptLogs limited = logs.append(List.of("🛰".repeat(2000)));
        assertEquals(List.of(line, "[TRUNCATED]"), limited.lines());
        assertSame(limited, limited.append(List.of("ignored")));
    }

    private static ShardTask pending() {
        return ShardTask.pending("run", new PlannedSlice(WindJobShard.SINGLE, null), NOW);
    }
}
