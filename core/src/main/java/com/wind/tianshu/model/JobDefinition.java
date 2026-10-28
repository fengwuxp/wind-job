package com.wind.tianshu.model;

import com.wind.tianshu.enums.JobDefinitionState;
import org.jspecify.annotations.NullMarked;

/**
 * 任务定义的执行信息视图；触发计划和工作生成配置不属于此视图。
 *
 * @param key 稳定任务身份
 * @param handlerKey 业务处理能力的稳定名称，不持久化 Java 类名作为路由
 * @param parameters 任务级参数的编码文本，编码约定由适配层维护
 * @param executionPolicy 执行与恢复配置
 * @param state 新运行的受理状态
 * @param version 存储生成的定义版本，供条件修改及运行快照追溯
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record JobDefinition(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy, JobDefinitionState state, long version) {
}
