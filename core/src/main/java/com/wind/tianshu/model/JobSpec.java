package com.wind.tianshu.model;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.Objects;

/**
 * 调用方表达的完整可管理配置；不含身份、版本、实例数或运行中游标。
 *
 * @param handlerKey 处理器契约标识，破坏性代码变化使用新标识
 * @param parameters 默认业务输入
 * @param executionPolicy 执行与恢复要求，不得超过已声明能力
 * @param sharding 逻辑分片配置，普通任务使用一片
 * @param schedule null 表示仅显式触发；更新为 null 会停用后续自动计划
 * @author wuxp
 * @since 2026-10-30
 */
@NullMarked
public record JobSpec(String handlerKey, String parameters, ExecutionPolicy executionPolicy, Sharding sharding,
                      @Nullable JobSchedule schedule) {
    public JobSpec {
        if (handlerKey.isBlank()) {
            throw new IllegalArgumentException("处理器标识不能为空");
        }
        Objects.requireNonNull(parameters, "默认参数不能为 null");
        Objects.requireNonNull(executionPolicy, "执行策略不能为空");
        Objects.requireNonNull(sharding, "逻辑分片不能为空");
    }
}
