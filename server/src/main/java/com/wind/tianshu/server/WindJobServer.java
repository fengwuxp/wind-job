package com.wind.tianshu.server;

import com.wind.tianshu.WindJobScheduler;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.spi.SchedulerClient;
import com.wind.tianshu.spi.SchedulerStore;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ExecutionAssignment;
import org.jspecify.annotations.NullMarked;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.function.BiConsumer;

/**
 * 保留原 Java 接入的调度门面。额外提供旧任意工作领取和无请求身份的治理操作。
 * 仅使用正式分片时可直接装配 {@link WindJobRuntime}。保留原构造器和历史方法直到旧调用方迁移。
 *
 * @author wuxp
 * @since 2026-10-29
 */
@NullMarked
public final class WindJobServer extends WindJobRuntime implements WindJobScheduler, SchedulerClient {

    private final SchedulerStore legacyStore;

    /** 使用支持旧协议的完整存储，扫描生命周期仍由宿主管理。 */
    public WindJobServer(SchedulerStore store, Clock clock, Duration leaseDuration) {
        super(store, clock, leaseDuration);
        this.legacyStore = store;
    }

    /** 自定义扫描诊断可并发收到两类扫描失败，回调须快速有界并自行脱敏。 */
    public WindJobServer(SchedulerStore store, Clock clock, Duration leaseDuration,
                         BiConsumer<ScanObservation, Throwable> scanFailureObserver) {
        super(store, clock, leaseDuration, scanFailureObserver);
        this.legacyStore = store;
    }

    @Override
    public JobDefinition pauseJob(JobKey jobKey, long expectedVersion) {
        return legacyStore.changeJobState(jobKey, expectedVersion, JobDefinitionState.PAUSED);
    }

    @Override
    public JobDefinition resumeJob(JobKey jobKey, long expectedVersion) {
        return legacyStore.changeJobState(jobKey, expectedVersion, JobDefinitionState.ENABLED);
    }

    @Override
    public JobDefinition retireJob(JobKey jobKey, long expectedVersion) {
        return legacyStore.changeJobState(jobKey, expectedVersion, JobDefinitionState.RETIRED);
    }

    @Override
    public JobRun cancelRun(String runId) {
        return legacyStore.requestCancellation(runId);
    }

    @Override
    public List<ExecutionAssignment> claim(ClaimWorkRequest request) {
        return legacyStore.claim(request, leaseDuration);
    }
}
