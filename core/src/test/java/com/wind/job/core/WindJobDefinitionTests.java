package com.wind.job.core;

import com.wind.job.core.definition.WindJobDefinition;
import com.wind.job.core.definition.WindJobDispatch;
import com.wind.job.core.definition.WindJobRetryPolicy;
import com.wind.job.core.definition.WindJobTrigger;
import com.wind.job.core.enums.DispatchMode;
import com.wind.job.core.enums.AttemptStatus;
import com.wind.job.core.enums.MisfirePolicy;
import com.wind.job.core.enums.OverlapPolicy;
import com.wind.job.core.protocol.ProtocolPreconditions;
import com.wind.job.core.protocol.ShardAttemptId;
import com.wind.job.core.protocol.WorkerCompleteRequest;
import com.wind.job.core.protocol.WorkerHeartbeatRequest;
import com.wind.job.core.protocol.WorkerPollRequest;
import com.wind.job.core.protocol.WorkerRegisterRequest;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WindJobDefinitionTests {

    @Test
    void testAutomaticRegistrationDefaultsAndExplicitOverrides() {
        WindJob job = new WindJob() {
            @Override
            public String getName() {
                return "billing";
            }

            @Override
            public void configure(WindJobDefinition.Builder builder) {
                builder.overlap(OverlapPolicy.BUFFER_ONE).misfire(MisfirePolicy.SKIP).failover(false)
                        .fixedRate(Duration.ofMinutes(5)).retryPolicy(WindJobRetryPolicy.of(1, Duration.ZERO, true));
            }

            @Override
            public void execute(WindJobContext context) {
                throw new AssertionError("生成定义不应执行业务");
            }
        };

        WindJobDefinition definition = job.toJobDefinition();

        assertTrue(job.isOverwrite());
        assertTrue(job.getIgnoreProfiles().isEmpty());
        assertEquals("billing", definition.jobCode());
        assertEquals("billing", definition.handlerName());
        assertEquals(DispatchMode.STANDALONE, definition.dispatch().mode());
        assertEquals(OverlapPolicy.BUFFER_ONE, definition.trigger().overlapPolicy());
        assertEquals(MisfirePolicy.SKIP, definition.trigger().misfirePolicy());
        assertFalse(definition.retryPolicy().failover());
        assertFalse(definition.withEnabled(false).enabled());
        assertTrue(definition.enabled());
    }

    @Test
    void testBroadcastTargetsAndStaticShardInvariants() {
        WindJobDispatch broadcast = WindJobDispatch.broadcast();
        List<WindJobDispatch.PlannedSlice> slices = broadcast.planSlices(List.of("a", "b", "a"));
        assertEquals(2, slices.size());
        assertEquals("b", slices.getLast().targetWorkerId());
        assertEquals(WindJobShard.of(1, 2), slices.getLast().shard());
        assertFalse(broadcast.supportsFailover());
        assertThrows(IllegalArgumentException.class, () -> new WindJobDispatch(DispatchMode.BROADCAST, 1, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> WindJobDispatch.sharding(WindJobDispatch.MAX_SHARD_COUNT + 1));
        assertThrows(IllegalArgumentException.class, () -> WindJobDispatch.sharding(2, "0=a,2=b"));
        assertThrows(IllegalArgumentException.class, () -> WindJobShard.of(-1, 1));
        assertThrows(IllegalArgumentException.class, () -> WindJobShard.of(1, 1));
        assertThrows(IllegalArgumentException.class, () -> WindJobShard.of(0, 0));
        assertEquals("east", WindJobDispatch.sharding("west", "east").planSlices(List.of()).getLast().shard().parameter());
    }

    @Test
    void testIndependentRetryAndFailoverBudgets() {
        WindJobRetryPolicy policy = WindJobRetryPolicy.of(2, Duration.ofSeconds(1), true);
        assertTrue(policy.canRetryOnFailure(2, true));
        assertFalse(policy.canRetryOnFailure(3, true));
        assertFalse(policy.canRetryOnFailure(1, false));
        assertFalse(policy.canFailover(1, 3, false));
        assertTrue(policy.canFailover(3, 3, true));
        assertFalse(policy.canFailover(4, 3, true));
    }

    @Test
    void testImmutableParameterSnapshotAndRequiredParameter() {
        WindJobDefinition.Builder builder = WindJobDefinition.builder("billing").manual()
                .parameter("tenant", "east")
                .parameter("minId", 100)
                .parameter("amount", 19.95)
                .parameter("tags", List.of("vip"));
        WindJobDefinition original = builder.build();
        builder.parameter("tenant", "west");
        WindJobContext context = WindJobContext.single("billing", original.parameters());

        assertEquals("east", context.requireParameter("tenant"));
        assertEquals(100L, context.getParameter("minId", 0L));
        assertEquals(100L, context.requireParameter("minId", Long.class));
        assertEquals(new BigDecimal("19.95"), context.requireParameter("amount", BigDecimal.class));
        assertEquals(List.of("vip"), context.getParameter("tags", List.of()));
        assertEquals(5, context.getParameter("limit", 5));
        assertThrows(IllegalArgumentException.class, () -> context.requireParameter("amount", Long.class));
        assertThrows(IllegalArgumentException.class, () -> context.requireParameter("tenant", Integer.class));
        assertThrows(IllegalArgumentException.class, () -> context.requireParameter("missing"));
        assertThrows(UnsupportedOperationException.class, () -> context.getParameters().clear());
    }

    @Test
    void testRejectInvalidInputsAndCountUnicodeCharacters() {
        String code = "𠀀".repeat(256);
        WindJobDefinition definition = WindJobDefinition.builder(code).manual().build();
        assertEquals(code, definition.jobCode());
        assertThrows(IllegalArgumentException.class, () -> WindJobDefinition.builder(code + "a").manual().build());
        assertThrows(IllegalArgumentException.class, () -> WindJobDefinition.builder("job", code + "a").manual().build());
        assertThrows(IllegalArgumentException.class, () -> WindJobContext.single(code + "a", Map.of()));
        assertThrows(IllegalArgumentException.class, () -> new WindJobTrigger(WindJobTrigger.TYPE_MANUAL, "unexpected", null, null, null));
        assertThrows(IllegalArgumentException.class, () -> WindJobDefinition.builder("job").build());
        assertThrows(IllegalArgumentException.class, () -> WindJobDefinition.builder("job").fixedRate(Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> WindJobDefinition.builder("job").fixedRate(Duration.ofNanos(100)));
    }

    @Test
    void testNamespacePreconditionsAndProtocolDefaulting() {
        assertEquals("default", ProtocolPreconditions.normalizeNamespace(null));
        assertEquals("sit-eu.1_a", ProtocolPreconditions.requireNamespace("sit-eu.1_a"));
        for (String invalid : List.of("", " ", ".", "..", "dev/sit", "环境", "a".repeat(65))) {
            assertFalse(ProtocolPreconditions.isValidNamespace(invalid), invalid);
            assertThrows(IllegalArgumentException.class, () -> ProtocolPreconditions.requireNamespace(invalid));
        }
        ShardAttemptId attemptId = new ShardAttemptId("run-1", 0, 1);
        assertEquals("default", new WorkerRegisterRequest(null, "nobe", "pod-1", Set.of("h"), 2, List.of()).namespace());
        assertEquals("sit", new WorkerPollRequest("sit", "nobe", "pod-1", 2, 0).namespace());
        assertEquals("default", new WorkerHeartbeatRequest("nobe", "pod-1", 1, List.of(), List.of()).namespace());
        assertEquals("dev", new WorkerCompleteRequest("dev", "nobe", "pod-1", attemptId,
                AttemptStatus.SUCCEEDED, false, null, List.of()).namespace());
    }
}
