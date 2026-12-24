package com.wind.tianshu.server.spi;

import org.jspecify.annotations.NullMarked;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 内置公平负载与滞留补领分片分配策略。
 *
 * <p>两阶段分配规则：
 * <ol>
 *   <li><b>公平配额阶段</b>：定向给当前节点的广播分片仅受物理空闲槽位限制，不挤占普通分片配额；
 *       非广播分片同时受全局/处理器均摊上限与单次运行按处理器活跃节点均摊上限双重约束，防止先轮询节点饥饿其他副本；</li>
 *   <li><b>滞留偷取阶段（Work-Stealing）</b>：若公平分配后节点仍有剩余槽位，则按原优先级补领已超过公平保护窗口（{@code stealable == true}）
 *       的非广播分片，消除伙伴节点突发故障或慢轮询导致的尾片空等。</li>
 * </ol>
 */
@NullMarked
public final class FairLoadShardAllocationStrategy implements WindShardAllocationStrategy {

    @Override
    public List<CandidateShard> allocate(PollingWorker pollingWorker, List<CandidateShard> pendingShards,
                                         ClusterLoadSnapshot clusterLoad) {
        int requestedSlots = pollingWorker.requestedSlots();
        if (requestedSlots <= 0 || pendingShards.isEmpty()) {
            return List.of();
        }
        String workerId = pollingWorker.workerId();
        int totalWorkers = Math.max(1, clusterLoad.activeWorkerCount());
        int totalActive = clusterLoad.activeLeasesByWorker().values().stream().mapToInt(Integer::intValue).sum();
        Map<String, Integer> pendingByHandler = new HashMap<>();
        int nonBroadcastPending = 0;
        for (CandidateShard shard : pendingShards) {
            if (!shard.isBroadcast()) {
                nonBroadcastPending++;
                pendingByHandler.merge(shard.handlerName(), 1, Integer::sum);
            }
        }
        int globalCap = Math.ceilDiv(totalActive + nonBroadcastPending, totalWorkers);
        int held = clusterLoad.workerTotalActive(workerId);
        int pickedNonBroadcast = 0;
        Map<String, Integer> pickedPerHandler = new HashMap<>();
        Map<String, Integer> pickedPerRun = new HashMap<>();
        Set<CandidateShard> selected = new LinkedHashSet<>();

        for (CandidateShard shard : pendingShards) {
            if (selected.size() == requestedSlots) {
                break;
            }
            if (!shard.matchesWorker(pollingWorker)) {
                continue;
            }
            if (shard.isBroadcast()) {
                selected.add(shard);
                continue;
            }
            int handlerWorkers = clusterLoad.activeWorkersForHandler(shard.handlerName());
            if (handlerWorkers < totalWorkers) {
                int handlerBatchCap = Math.ceilDiv(pendingByHandler.getOrDefault(shard.handlerName(), 0), handlerWorkers);
                if (pickedPerHandler.getOrDefault(shard.handlerName(), 0) >= handlerBatchCap) {
                    continue;
                }
            } else if (held + pickedNonBroadcast >= globalCap) {
                continue;
            }
            int runCap = Math.ceilDiv(shard.shardTotal(), handlerWorkers);
            int inRun = clusterLoad.workerActiveInRun(shard.runId(), workerId);
            if (inRun + pickedPerRun.getOrDefault(shard.runId(), 0) < runCap) {
                selected.add(shard);
                pickedNonBroadcast++;
                pickedPerHandler.merge(shard.handlerName(), 1, Integer::sum);
                pickedPerRun.merge(shard.runId(), 1, Integer::sum);
            }
        }

        if (selected.size() < requestedSlots) {
            for (CandidateShard shard : pendingShards) {
                if (shard.stealable() && !shard.isBroadcast() && shard.matchesWorker(pollingWorker)) {
                    selected.add(shard);
                    if (selected.size() == requestedSlots) {
                        break;
                    }
                }
            }
        }
        return List.copyOf(selected);
    }
}
