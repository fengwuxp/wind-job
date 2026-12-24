package com.wind.tianshu.server.spi;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 服务端分片分配算法策略扩展点（SPI）。
 *
 * <p>职责与边界：
 * <ul>
 *   <li>根据单次轮询节点的空闲槽位、支持处理器集合以及当前应用集群负载快照，从待领取候选中计算本次拟授予的分片顺序列表；</li>
 *   <li>仅负责无状态的分配算法决策，不直接读写数据库或持有锁；最终租约归属仍由 {@code ShardLeaseCoordinator} 通过数据库乐观条件更新原子裁决；</li>
 *   <li>实现类必须保证线程安全，不得修改传入快照，也不得返回超出节点能力或定向给其他节点的广播分片。</li>
 * </ul>
 */
@NullMarked
@FunctionalInterface
public interface WindShardAllocationStrategy {

    /**
     * 为当前发起长轮询的 Worker 选择本轮拟领取的候选分片。
     *
     * <p>实现约束：
     * <ul>
     *   <li>仅可从 {@code pendingShards} 中选取满足 {@link CandidateShard#matchesWorker(PollingWorker)} 的分片；</li>
     *   <li>返回列表长度不得超过 {@code pollingWorker.requestedSlots()}，且元素不得重复；</li>
     *   <li>调用方协调器会对返回结果做二次边界与归属校验，非法或越界项将被安全剔除。</li>
     * </ul>
     *
     * @param pollingWorker 发起本次轮询的节点身份、申请槽位数与已注册处理器能力
     * @param pendingShards 按调度优先级（最早可领取时刻、运行标识、分片序号）排序的待领取候选列表
     * @param clusterLoad   当前应用在轮询时刻的活跃节点与在途租约负载快照
     * @return 按授予优先级排列的候选分片列表，无可领取分片时返回空列表
     */
    List<CandidateShard> allocate(PollingWorker pollingWorker, List<CandidateShard> pendingShards,
                                  ClusterLoadSnapshot clusterLoad);

    /**
     * 获取内置的公平负载与滞留补领分配策略实例。
     *
     * @return 默认公平分配策略
     */
    static WindShardAllocationStrategy fairLoad() {
        return new FairLoadShardAllocationStrategy();
    }

    /**
     * 发起领取轮询的 Worker 节点能力与空闲容量视图。
     *
     * @param workerId          当前轮询进程唯一标识
     * @param requestedSlots    本次轮询可接收的最大空闲槽位数（非正数表示当前无可用容量）
     * @param supportedHandlers 该节点注册声明支持的处理器名称只读集合
     */
    record PollingWorker(String workerId, int requestedSlots, Set<String> supportedHandlers) {

        public PollingWorker {
            supportedHandlers = Set.copyOf(supportedHandlers);
        }
    }

    /**
     * 待分配逻辑分片的调度拓扑投影（隐藏业务参数载荷，仅暴露分配决策所需的身份与约束）。
     *
     * @param runId          所属运行唯一标识
     * @param shardIndex     分片在运行内的零基序号
     * @param handlerName    目标业务处理器名称
     * @param shardTotal     所属运行的总分片数（至少为 1）
     * @param targetWorkerId 广播模式锁定的目标节点标识，非广播分片为 {@code null}
     * @param stealable      是否已超过公平分配保护窗口（仅非广播分片在滞留超窗后允许空闲节点跨配额补领）
     */
    record CandidateShard(String runId, int shardIndex, String handlerName, int shardTotal,
                          @Nullable String targetWorkerId, boolean stealable) {

        /**
         * 构造尚处于公平分配窗口内的候选分片。
         *
         * @param runId          所属运行唯一标识
         * @param shardIndex     分片零基序号
         * @param handlerName    目标处理器名称
         * @param shardTotal     所属运行总分片数
         * @param targetWorkerId 广播定向目标节点，非广播为 {@code null}
         */
        public CandidateShard(String runId, int shardIndex, String handlerName, int shardTotal,
                              @Nullable String targetWorkerId) {
            this(runId, shardIndex, handlerName, shardTotal, targetWorkerId, false);
        }

        /**
         * 判断当前分片是否为绑定固定节点的广播分片。
         *
         * @return 存在定向目标节点时返回 {@code true}
         */
        public boolean isBroadcast() {
            return targetWorkerId != null;
        }

        /**
         * 判断指定轮询节点是否具备执行本分片的处理器能力与定向归属资格。
         *
         * @param worker 待核验的轮询节点
         * @return 处理器匹配且满足广播定向约束时返回 {@code true}
         */
        public boolean matchesWorker(PollingWorker worker) {
            if (!worker.supportedHandlers().contains(handlerName)) {
                return false;
            }
            return targetWorkerId == null || targetWorkerId.equals(worker.workerId());
        }
    }

    /**
     * 应用集群在轮询时刻的只读活跃节点与在途租约负载快照。
     *
     * @param activeWorkerCount       当前应用在线活跃节点总数
     * @param activeWorkersByHandler  各处理器名称对应的在线活跃节点数（支持异构或灰度节点拓扑按处理器精准算配额）
     * @param activeLeasesByWorker    各节点当前持有的未过期在途租约总数
     * @param activeRunShardsByWorker 各运行下每个节点当前持有的在途分片数映射
     */
    record ClusterLoadSnapshot(int activeWorkerCount,
                               Map<String, Integer> activeWorkersByHandler,
                               Map<String, Integer> activeLeasesByWorker,
                               Map<String, Map<String, Integer>> activeRunShardsByWorker) {

        public ClusterLoadSnapshot {
            activeWorkersByHandler = Map.copyOf(activeWorkersByHandler);
            activeLeasesByWorker = Map.copyOf(activeLeasesByWorker);
            Map<String, Map<String, Integer>> runs = new HashMap<>();
            activeRunShardsByWorker.forEach((runId, leases) -> runs.put(runId, Map.copyOf(leases)));
            activeRunShardsByWorker = Map.copyOf(runs);
        }

        /**
         * 构造同构集群负载快照（所有在线节点支持相同处理器集合时使用）。
         *
         * @param activeWorkerCount       当前应用在线活跃节点总数
         * @param activeLeasesByWorker    各节点持有的有效租约总数
         * @param activeRunShardsByWorker 各运行下每个节点持有的有效分片数
         */
        public ClusterLoadSnapshot(int activeWorkerCount, Map<String, Integer> activeLeasesByWorker,
                                   Map<String, Map<String, Integer>> activeRunShardsByWorker) {
            this(activeWorkerCount, Map.of(), activeLeasesByWorker, activeRunShardsByWorker);
        }

        /**
         * 查询指定节点当前在全应用范围内持有的在途租约总数。
         *
         * @param workerId 节点标识
         * @return 在途租约数，无在途租约时返回 0
         */
        public int workerTotalActive(String workerId) {
            return activeLeasesByWorker.getOrDefault(workerId, 0);
        }

        /**
         * 查询指定节点在某次运行内当前持有的在途分片数。
         *
         * @param runId    运行标识
         * @param workerId 节点标识
         * @return 该运行内的在途分片数，无在途分片时返回 0
         */
        public int workerActiveInRun(String runId, String workerId) {
            return activeRunShardsByWorker.getOrDefault(runId, Map.of()).getOrDefault(workerId, 0);
        }

        /**
         * 查询当前在线且支持指定处理器的活跃节点数（至少返回 1，防止除零）。
         *
         * @param handlerName 处理器名称
         * @return 支持该处理器的活跃节点数
         */
        public int activeWorkersForHandler(String handlerName) {
            int count = activeWorkersByHandler.getOrDefault(handlerName, activeWorkerCount);
            return Math.max(1, count);
        }
    }
}
