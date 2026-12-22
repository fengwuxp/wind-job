package com.wind.tianshu;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.LeaseRenewal;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import com.wind.tianshu.support.H2SchedulerStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import tools.jackson.databind.node.ObjectNode;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 领取和续租的存储时间样本行为。
 *
 * @author wuxp
 * @since 2026-10-29
 */
class ShardAuthorizationTimeTests extends AbstractJdbcTests {

    @BeforeEach
    void declareHandlers() {
        declareTestHandler("scan");
    }

    private static final Duration LEASE = Duration.ofSeconds(10);

    @Test
    void testClaimReplayKeepsGrantButSamplesCurrentStoreTime() {
        var request = prepare(2);
        var first = store.claimShards(request, LEASE);
        assertEquals(2, first.size());
        assertTrue(first.stream().allMatch(value -> value.storeTime().equals(NOW)));
        clock.advance(Duration.ofSeconds(4));

        var replay = peer.claimShards(request, LEASE);
        assertEquals(2, replay.size());
        String savedReceipt = jdbc.queryForObject("SELECT record_value FROM simulation_record WHERE record_kind = 'claim'", String.class);
        assertFalse(mapper.readTree(savedReceipt).get("assignments").get(0).has("storeTime"));
        for (int i = 0; i < first.size(); i++) {
            assertEquals(first.get(i).context(), replay.get(i).context());
            assertEquals(first.get(i).leaseExpiresAt(), replay.get(i).leaseExpiresAt());
            assertEquals(first.get(i).deadlineAt(), replay.get(i).deadlineAt());
            assertEquals(NOW.plusSeconds(4), replay.get(i).storeTime());
        }
        clock.advance(Duration.ofSeconds(6));
        assertEquals(SchedulerError.EXECUTION_EXPIRED,
                assertThrows(SchedulerException.class, () -> peer.claimShards(request, LEASE)).getError());
        assertEquals(2, jdbc.queryForObject("SELECT COUNT(*) FROM simulation_record WHERE record_kind = 'attempt'", Integer.class));
    }

    /** 续租只延长当前授权。原领取回执仍受首次窗口约束，不允许错配的输入随原身份重放。 */
    @Test
    void testReplayAfterRenewalPreservesOriginalInputAndWindow() {
        var request = prepare(1);
        var first = store.claimShards(request, LEASE).getFirst();
        clock.advance(Duration.ofSeconds(4));
        var renewed = peer.renew(first.context().attemptId(), "worker", LEASE);
        assertTrue(renewed.leaseExpiresAt().isAfter(first.leaseExpiresAt()));
        String original = jdbc.queryForObject("SELECT record_value FROM simulation_record WHERE record_kind='claim'", String.class);
        var receipt = mapper.readTree(original);
        var recorded = (ObjectNode) receipt.required("assignments").get(0);
        recorded.put("parameters", "wrong-input");
        String update = "UPDATE simulation_record SET record_value=? WHERE record_kind='claim'";
        assertEquals(1, jdbc.update(update, mapper.writeValueAsString(receipt)));
        assertEquals(SchedulerError.STATE_CONFLICT,
                assertThrows(SchedulerException.class, () -> peer.claimShards(request, LEASE)).getError());
        recorded.put("parameters", first.parameters());
        recorded.set("leaseExpiresAt", mapper.valueToTree(first.leaseExpiresAt().plusSeconds(1)));
        assertEquals(1, jdbc.update(update, mapper.writeValueAsString(receipt)));
        assertEquals(SchedulerError.STATE_CONFLICT,
                assertThrows(SchedulerException.class, () -> peer.claimShards(request, LEASE)).getError());
        assertEquals(1, jdbc.update(update, original));
        var replay = peer.claimShards(request, LEASE).getFirst();
        assertEquals(first.parameters(), replay.parameters());
        assertEquals(first.leaseExpiresAt(), replay.leaseExpiresAt());
        clock.advance(Duration.ofSeconds(6));
        assertEquals(SchedulerError.EXECUTION_EXPIRED,
                assertThrows(SchedulerException.class, () -> peer.claimShards(request, LEASE)).getError());
        assertEquals(renewed.leaseExpiresAt(), store.findAttempt(first.context().attemptId()).leaseExpiresAt());
    }

    @Test
    void testRenewalSamplesStoreTimeAndReportsStopIntent() {
        var request = prepare(1);
        var assignment = store.claimShards(request, LEASE).getFirst();
        clock.advance(Duration.ofSeconds(4));
        var renewal = peer.renew(assignment.context().attemptId(), "worker", LEASE);
        assertEquals(NOW.plusSeconds(4), renewal.storeTime());
        assertEquals(NOW.plusSeconds(14), renewal.leaseExpiresAt());
        assertFalse(renewal.stopRequested());
        store.requestCancellation(assignment.context().runId());
        clock.advance(Duration.ofSeconds(1));
        var stopped = peer.renew(assignment.context().attemptId(), "worker", LEASE);
        assertEquals(NOW.plusSeconds(5), stopped.storeTime());
        assertTrue(stopped.stopRequested());
    }

    @Test
    void testMissingWireTimeIsRejectedWithoutFabrication() {
        var response = new LeaseRenewal(NOW.plusSeconds(10), false, NOW);
        var object = (tools.jackson.databind.node.ObjectNode) mapper.readTree(mapper.writeValueAsString(response));
        object.remove("storeTime");
        assertThrows(RuntimeException.class, () -> mapper.treeToValue(object, LeaseRenewal.class));

        var assignment = store.claimShards(prepare(1), LEASE).getFirst();
        var assignmentObject = (tools.jackson.databind.node.ObjectNode) mapper.readTree(mapper.writeValueAsString(assignment));
        assignmentObject.remove("storeTime");
        assertThrows(RuntimeException.class, () -> mapper.treeToValue(assignmentObject, ShardExecutionAssignment.class));
    }

    @Test
    void testClaimAndRenewEachUseOneStoreTimeSample() {
        var request = prepare(2);
        AtomicInteger reads = new AtomicInteger();
        Clock stepping = new Clock() {
            @Override public ZoneId getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(ZoneId zone) { return this; }
            @Override public Instant instant() { return NOW.plusSeconds(reads.getAndIncrement()); }
        };
        var candidate = new H2SchedulerStore(jdbc, transactionManager, mapper, stepping);
        var assignments = candidate.claimShards(request, LEASE);
        assertEquals(1, reads.get());
        assertTrue(assignments.stream().allMatch(value -> value.storeTime().equals(NOW)));
        var renewal = candidate.renew(assignments.getFirst().context().attemptId(), "worker", LEASE);
        assertEquals(2, reads.get());
        assertEquals(NOW.plusSeconds(1), renewal.storeTime());
    }

    private ClaimWorkRequest prepare(int count) {
        JobKey key = new JobKey("billing", "authority-time");
        var policy = new ExecutionPolicy(2, true, Duration.ZERO, Duration.ofMinutes(1), null);
        var definition = store.createJob(key, "scan", "input", policy, JobDefinitionState.ENABLED, new Sharding(count, Map.of()));
        store.acceptShardRun(key, definition.version(), "trigger", NOW, null);
        return new ClaimWorkRequest("billing", "worker", "claim", testHandler("scan"), count);
    }
}
