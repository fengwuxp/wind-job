package com.wind.tianshu.server.service;

import com.wind.tianshu.server.domain.Job;
import com.wind.tianshu.server.domain.JobConfig;
import com.wind.tianshu.server.domain.JobKey;
import com.wind.tianshu.server.domain.Run;
import com.wind.tianshu.server.domain.enums.TriggerType;
import com.wind.tianshu.server.store.Store;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.dao.DuplicateKeyException;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * 任务管理：创建、修改、启停、删除与手动触发。修改类操作以调用方读到的版本为条件，版本不一致时拒绝。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public final class JobService {

    private final Store store;

    private final RunOperations operations;

    private final Clock clock;

    public JobService(Store store, Clock clock) {
        this.store = store;
        this.operations = new RunOperations(store);
        this.clock = clock;
    }

    /**
     * @param key     任务身份
     * @param config  任务配置
     * @param enabled 是否启用计划触发
     * @return 新任务
     * @throws JobOperationException 任务已存在
     */
    public Job create(JobKey key, JobConfig config, boolean enabled) {
        Job job = Job.create(key, config, enabled, clock.instant());
        try {
            store.jobs().insert(job, clock.instant());
        } catch (DuplicateKeyException e) {
            throw JobOperationException.conflict("任务已存在：" + key);
        }
        return job;
    }

    /**
     * 替换配置；在途运行继续使用创建时的配置快照。
     *
     * @param key             任务身份
     * @param config          新配置
     * @param expectedVersion 调用方读到的版本
     * @return 更新后的任务
     */
    public Job update(JobKey key, JobConfig config, long expectedVersion) {
        Instant now = clock.instant();
        return save(requireVersion(key, expectedVersion).reconfigure(config, now), now);
    }

    public Job enable(JobKey key, long expectedVersion) {
        Instant now = clock.instant();
        return save(requireVersion(key, expectedVersion).enable(now), now);
    }

    public Job disable(JobKey key, long expectedVersion) {
        return save(requireVersion(key, expectedVersion).disable(), clock.instant());
    }

    /**
     * 删除任务；存在运行中的运行时拒绝，历史运行保留。
     *
     * @param key             任务身份
     * @param expectedVersion 调用方读到的版本
     */
    public void delete(JobKey key, long expectedVersion) {
        store.tx().executeWithoutResult(status -> {
            requireVersion(key, expectedVersion);
            if (store.runs().hasRunning(key)) {
                throw JobOperationException.conflict("任务存在运行中的运行，不能删除：" + key);
            }
            if (!store.jobs().delete(key, expectedVersion)) {
                throw JobOperationException.conflict("任务版本已变化：" + key);
            }
        });
    }

    /**
     * 手动触发。同一请求号重复提交返回同一个运行。
     *
     * @param key          任务身份
     * @param requestId    调用方请求号，重试时保持不变
     * @param jobParameter 本次覆盖的任务参数；为空时使用任务配置
     * @return 运行
     */
    public Run trigger(JobKey key, String requestId, @Nullable String jobParameter) {
        String triggerKey = Run.manualTriggerKey(requestId);
        return Objects.requireNonNull(store.tx().execute(status -> {
            Job job = require(key);
            JobConfig config = jobParameter == null ? job.config()
                    : job.config().toBuilder().jobParameter(jobParameter).build();
            Instant now = clock.instant();
            return operations.launch(key, config, TriggerType.MANUAL, triggerKey, now, null, null, now);
        }));
    }

    public Job find(JobKey key) {
        return require(key);
    }

    public List<Job> list(String app) {
        return store.jobs().list(JobKey.requireIdentifier(app, "app"));
    }

    private Job save(Job changed, Instant now) {
        if (!store.jobs().update(changed, now)) {
            throw JobOperationException.conflict("任务版本已变化：" + changed.key());
        }
        return new Job(changed.key(), changed.config(), changed.enabled(), changed.nextFireTime(),
                changed.version() + 1);
    }

    private Job requireVersion(JobKey key, long expectedVersion) {
        Job job = require(key);
        if (job.version() != expectedVersion) {
            throw JobOperationException.conflict("任务版本已变化：" + key);
        }
        return job;
    }

    private Job require(JobKey key) {
        return store.jobs().find(key).orElseThrow(() -> JobOperationException.notFound("任务不存在：" + key));
    }
}
