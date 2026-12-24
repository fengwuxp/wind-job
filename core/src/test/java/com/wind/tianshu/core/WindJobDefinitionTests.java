package com.wind.tianshu.core;

import com.wind.tianshu.core.definition.WindJobDefinition;
import com.wind.tianshu.core.definition.WindJobDispatch;
import com.wind.tianshu.core.definition.WindJobRetryPolicy;
import com.wind.tianshu.core.definition.WindJobTrigger;
import com.wind.tianshu.core.enums.DispatchMode;
import com.wind.tianshu.core.enums.MisfirePolicy;
import com.wind.tianshu.core.enums.OverlapPolicy;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;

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
}
