package com.wind.tianshu.model;

import com.wind.tianshu.enums.JobDefinitionState;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * 任务定义的不可变视图，配置版本同时约束执行要求与计划生效。
 *
 * @param key 稳定任务身份
 * @param handlerKey 业务处理能力的稳定名称，不持久化 Java 类名作为路由
 * @param parameters 任务级参数的编码文本，编码约定由适配层维护
 * @param executionPolicy 执行与恢复配置
 * @param state 新运行的受理状态
 * @param version 存储生成的定义版本，供条件修改及运行快照追溯
 * @param sharding 固定分片配置；null 表示旧任意工作协议，不能推断为单片
 * @param handlerCapability 可信应用声明快照；null 表示无版本的旧定义
 * @param schedule 周期计划；null 表示仅显式触发，旧数据缺字段按此处理
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record JobDefinition(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy, JobDefinitionState state, long version,
                            @Nullable Sharding sharding, @Nullable HandlerCapability handlerCapability, @Nullable JobSchedule schedule) {
    public JobDefinition(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy, JobDefinitionState state, long version,
                         @Nullable Sharding sharding, @Nullable HandlerCapability handlerCapability) {
        this(key, handlerKey, parameters, executionPolicy, state, version, sharding, handlerCapability, null);
    }
    public JobDefinition(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy, JobDefinitionState state, long version) {
        this(key, handlerKey, parameters, executionPolicy, state, version, null, null);
    }

    public JobDefinition(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy, JobDefinitionState state, long version, @Nullable Sharding sharding) {
        this(key, handlerKey, parameters, executionPolicy, state, version, sharding, null);
    }
}
