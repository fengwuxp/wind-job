package com.wind.tianshu.model;

import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.RunTriggerType;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;

/**
 * 一轮逻辑运行的不可变查询视图；受理成功仅表示持久化意图。
 *
 * @param runId 受理时生成的运行标识
 * @param jobKey 所属任务
 * @param definitionVersion 受理时冻结的定义版本
 * @param handlerKey 冻结的业务处理能力
 * @param parameters 冻结的任务级参数
 * @param executionPolicy 冻结的执行参数，重试不读取最新定义
 * @param triggerId 任务作用域内的触发去重身份；人工请求与计划触发须区分命名空间
 * @param scheduledAt 原计划时间，使用 UTC 时间点，不随实际开始时间改变
 * @param acceptedAt 本轮受理时间，整轮运行期限从此计算，不从历史计划时间计算
 * @param state 运行状态
 * @param cancelRequestedAt 取消请求的接受时间；不表示已经停止
 * @param version 存储生成的运行版本，供并发条件更新
 * @param sharding 受理时冻结的固定分片配置；null 表示旧任意工作协议
 * @param handlerCapability 受理时冻结的处理器声明；null 表示旧定义
 * @param schedule 受理时冻结的计划配置，手动触发也可携带当时配置；旧数据为 null
 * @param trigger 受理来源和合并原因；旧正式运行缺字段映射为 MANUAL，不转换测试候选历史
 * @param sourceRunId 历史重跑的直接来源运行；普通运行及旧数据为 null
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record JobRun(String runId, JobKey jobKey, long definitionVersion, String handlerKey, String parameters, ExecutionPolicy executionPolicy,
                     String triggerId, Instant scheduledAt, Instant acceptedAt, JobRunState state, @Nullable Instant cancelRequestedAt, long version,
                     @Nullable Sharding sharding, @Nullable HandlerCapability handlerCapability, @Nullable JobSchedule schedule,
                     @Nullable RunTriggerType trigger, @Nullable String sourceRunId) {

    public JobRun {
        if (trigger == null) {
            trigger = RunTriggerType.MANUAL;
        }
    }

    public JobRun(String runId, JobKey jobKey, long definitionVersion, String handlerKey, String parameters, ExecutionPolicy executionPolicy,
                  String triggerId, Instant scheduledAt, Instant acceptedAt, JobRunState state, @Nullable Instant cancelRequestedAt, long version,
                  @Nullable Sharding sharding, @Nullable HandlerCapability handlerCapability, @Nullable JobSchedule schedule,
                  @Nullable RunTriggerType trigger) {
        this(runId, jobKey, definitionVersion, handlerKey, parameters, executionPolicy, triggerId, scheduledAt, acceptedAt, state,
                cancelRequestedAt, version, sharding, handlerCapability, schedule, trigger, null);
    }

    public JobRun(String runId, JobKey jobKey, long definitionVersion, String handlerKey, String parameters, ExecutionPolicy executionPolicy,
                  String triggerId, Instant scheduledAt, Instant acceptedAt, JobRunState state, @Nullable Instant cancelRequestedAt, long version,
                  @Nullable Sharding sharding, @Nullable HandlerCapability handlerCapability) {
        this(runId, jobKey, definitionVersion, handlerKey, parameters, executionPolicy, triggerId, scheduledAt, acceptedAt, state,
                cancelRequestedAt, version, sharding, handlerCapability, null, RunTriggerType.MANUAL, null);
    }
    public JobRun(String runId, JobKey jobKey, long definitionVersion, String handlerKey, String parameters, ExecutionPolicy executionPolicy, String triggerId, Instant scheduledAt, Instant acceptedAt, JobRunState state, @Nullable Instant cancelRequestedAt, long version) {
        this(runId, jobKey, definitionVersion, handlerKey, parameters, executionPolicy, triggerId, scheduledAt, acceptedAt, state, cancelRequestedAt, version, null, null);
    }

    public JobRun(String runId, JobKey jobKey, long definitionVersion, String handlerKey, String parameters, ExecutionPolicy executionPolicy, String triggerId, Instant scheduledAt, Instant acceptedAt, JobRunState state, @Nullable Instant cancelRequestedAt, long version, @Nullable Sharding sharding) {
        this(runId, jobKey, definitionVersion, handlerKey, parameters, executionPolicy, triggerId, scheduledAt, acceptedAt, state, cancelRequestedAt, version, sharding, null);
    }
}
