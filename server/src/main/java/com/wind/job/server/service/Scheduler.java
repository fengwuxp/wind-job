package com.wind.job.server.service;

import com.wind.job.server.clock.WindAuthoritativeClock;
import com.wind.job.server.observability.AsyncAlertDispatcher;
import com.wind.job.server.observability.ServerMetrics;
import com.wind.job.server.spi.WindJobTriggerStrategy;
import com.wind.job.server.spi.WindShardAllocationStrategy;
import com.wind.job.server.store.Store;
import org.jspecify.annotations.NullMarked;

/**
 * 单个调度副本的核心协调组件装配上下文。各组件共享权威时钟、运行指标与本地长轮询协调器，跨副本互斥由数据库保证。
 *
 * @param governance 管理与控制台治理用例服务
 * @param leases     Worker 节点注册、领取、心跳与完成结算协调器
 * @param triggers   作业定义保存与到期计划触发协调器
 * @param reaper     回收过期租约和离线节点，按留存期清理历史与审计
 * @param broker     异步长轮询挂起与唤醒协调器
 * @param metrics    本副本运行指标注册表
 */
@NullMarked
public record Scheduler(JobGovernanceService governance, ShardLeaseCoordinator leases,
                        JobTriggerCoordinator triggers, ExpiredLeaseReaper reaper, WindJobLongPollBroker broker,
                        ServerMetrics metrics) {

    /**
     * 使用默认指标注册表且不开启外部告警通道，在同一调度存储上装配相互协调的用例组件。
     *
     * @param store      已初始化的调度存储
     * @param clock      集群权威时间源
     * @param settings   调度参数边界
     * @param strategy   计划触发推演策略
     * @param allocation 分片分配算法策略
     * @return 单副本核心组件上下文
     */
    public static Scheduler create(Store store, WindAuthoritativeClock clock, SchedulerSettings settings,
                                   WindJobTriggerStrategy strategy, WindShardAllocationStrategy allocation) {
        ServerMetrics metrics = new ServerMetrics(clock);
        return create(store, clock, settings, strategy, allocation, metrics, AsyncAlertDispatcher.noop(metrics));
    }

    /**
     * 指定运行指标注册表与异步告警派发器，在同一调度存储上装配相互协调的用例组件。
     *
     * @param store      已初始化的调度存储
     * @param clock      集群权威时间源
     * @param settings   调度参数边界
     * @param strategy   计划触发推演策略
     * @param allocation 分片分配算法策略
     * @param metrics    本副本运行指标注册表
     * @param alerts     事务外的有界异步告警派发器
     * @return 单副本核心组件上下文
     */
    public static Scheduler create(Store store, WindAuthoritativeClock clock, SchedulerSettings settings,
                                   WindJobTriggerStrategy strategy, WindShardAllocationStrategy allocation,
                                   ServerMetrics metrics, AsyncAlertDispatcher alerts) {
        metrics.bindBacklogSupplier(() -> store.shards().dueBacklog(clock.now()));
        WindJobLongPollBroker broker = new WindJobLongPollBroker(store.shards(), clock, settings, metrics);
        JobRunCoordinator runs = new JobRunCoordinator(store, clock, strategy, settings, broker, metrics, alerts);
        JobTriggerCoordinator triggers = new JobTriggerCoordinator(store, clock, strategy, settings, runs);
        return new Scheduler(new JobGovernanceService(store, clock, triggers, runs, settings),
                new ShardLeaseCoordinator(store, clock, settings, allocation, triggers, runs, broker, metrics, alerts),
                triggers, new ExpiredLeaseReaper(store, clock, settings, runs, metrics), broker, metrics);
    }
}
