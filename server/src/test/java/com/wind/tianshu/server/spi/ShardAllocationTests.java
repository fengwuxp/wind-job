package com.wind.tianshu.server.spi;

import com.wind.tianshu.server.spi.WindShardAllocationStrategy.CandidateShard;
import com.wind.tianshu.server.spi.WindShardAllocationStrategy.ClusterLoadSnapshot;
import com.wind.tianshu.server.spi.WindShardAllocationStrategy.PollingWorker;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ShardAllocationTests {

    private final WindShardAllocationStrategy allocator = WindShardAllocationStrategy.fairLoad();

    @Test
    void testActiveLeasesReduceRunQuotaButPinnedTasksStayLocal() {
        CandidateShard shard0 = new CandidateShard("a", 0, "sync", 5, null);
        CandidateShard shard1 = new CandidateShard("a", 1, "sync", 5, null);
        CandidateShard shard2 = new CandidateShard("b", 0, "sync", 3, "other");
        CandidateShard shard3 = new CandidateShard("b", 1, "sync", 3, "pod");
        CandidateShard shard4 = new CandidateShard("c", 0, "cleanup", 1, null);
        List<CandidateShard> pending = List.of(shard0, shard1, shard2, shard3, shard4);
        ClusterLoadSnapshot load = new ClusterLoadSnapshot(3, Map.of("pod", 1), Map.of("a", Map.of("pod", 1)));

        assertEquals(List.of(shard0, shard3),
                allocator.allocate(new PollingWorker("pod", 4, Set.of("sync")), pending, load));
        assertEquals(List.of(shard0),
                allocator.allocate(new PollingWorker("pod", 1, Set.of("sync")), pending, load));
    }

    @Test
    void testWorkStealingUsesOnlyRemainingSlotsAfterFairAllocation() {
        CandidateShard first = new CandidateShard("a", 0, "sync", 2, null, true);
        CandidateShard stalled = new CandidateShard("a", 1, "sync", 2, null, true);
        CandidateShard remote = new CandidateShard("b", 0, "sync", 1, "other", true);
        CandidateShard unsupported = new CandidateShard("c", 0, "cleanup", 1, null, true);
        CandidateShard fresh = new CandidateShard("d", 0, "sync", 1, null);
        List<CandidateShard> pending = List.of(first, stalled, remote, unsupported, fresh);
        ClusterLoadSnapshot load = new ClusterLoadSnapshot(2, Map.of(), Map.of());

        assertEquals(List.of(first, fresh),
                allocator.allocate(new PollingWorker("pod", 2, Set.of("sync")), pending, load));
        assertEquals(List.of(first, fresh, stalled),
                allocator.allocate(new PollingWorker("pod", 5, Set.of("sync")), pending, load));
    }

    @Test
    void testHeterogeneousHandlerQuotaUsesOnlyEligibleWorkersAndBroadcastDoesNotStarveNormalShards() {
        CandidateShard broadcast = new CandidateShard("b", 0, "sync", 2, "report-pod");
        CandidateShard report0 = new CandidateShard("r", 0, "heavyReport", 2, null);
        CandidateShard report1 = new CandidateShard("r", 1, "heavyReport", 2, null);
        List<CandidateShard> pending = List.of(broadcast, report0, report1);
        ClusterLoadSnapshot load = new ClusterLoadSnapshot(10, Map.of("sync", 10, "heavyReport", 1),
                Map.of("report-pod", 1), Map.of());

        List<CandidateShard> allocated = allocator.allocate(
                new PollingWorker("report-pod", 4, Set.of("sync", "heavyReport")), pending, load);
        assertEquals(List.of(broadcast, report0, report1), allocated);
    }

    @Test
    void testStandaloneJobsAreSpreadAcrossPollingNodes() {
        List<CandidateShard> pending = new ArrayList<>();
        for (int index = 0; index < 12; index++) {
            pending.add(new CandidateShard("run" + index, 0, "export", 1, null));
        }

        Map<String, Integer> leased = new HashMap<>();
        for (String worker : List.of("pod0", "pod1", "pod2")) {
            List<CandidateShard> picks = allocator.allocate(new PollingWorker(worker, 10, Set.of("export")), pending,
                    new ClusterLoadSnapshot(3, leased, Map.of()));
            leased.put(worker, picks.size());
            pending.removeAll(picks);
        }
        assertEquals(Map.of("pod0", 4, "pod1", 4, "pod2", 4), leased);
    }
}
