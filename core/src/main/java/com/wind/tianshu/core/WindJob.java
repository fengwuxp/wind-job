package com.wind.tianshu.core;

import com.wind.tianshu.core.definition.WindJobDefinition;
import org.jspecify.annotations.NullMarked;

import java.util.Set;

/**
 * 自带代码调度定义并在 Worker 注册时自动同步的作业接口（“代码即配置”形态）。
 *
 * <p>职责与组合边界：
 * <ul>
 *   <li>在 {@link WindJobHandler} 执行能力之上叠加启动期作业定义声明职责，可与 {@link WindCursorJobHandler} 自由组合实现代码声明式游标批处理作业；</li>
 *   <li>若仅希望提供可被控制台多作业复用的纯处理器，请直接实现 {@link WindJobHandler} 而不要实现本接口；</li>
 *   <li>通过 {@link #isOverwrite()} 控制应用发版重启时是否覆盖控制台线上改配，通过 {@link #getIgnoreProfiles()} 控制本地或特定环境跳过定义自动同步。</li>
 * </ul>
 */
@NullMarked
public interface WindJob extends WindJobHandler {

    /**
     * 配置当前代码作业的触发规则、分发拓扑、重试策略、超时与默认参数。
     *
     * <p>传入的构建器已默认将 {@code jobCode} 与 {@code handlerName} 预置为 {@link #getName()}；
     * 实现方至少必须指定一种触发规则（如 {@code cron}、{@code fixedRate}、{@code fixedDelay} 或 {@code manual}）。
     *
     * @param job 预填处理器身份的作业定义构建器
     */
    void configure(WindJobDefinition.Builder job);

    /**
     * 声明服务端已存在同名作业编码时，Worker 启动注册是否以代码定义覆盖既有配置。
     *
     * @return 默认返回 {@code true}（代码权威覆盖）；返回 {@code false} 时仅在作业首次创建时写入，保留运维在控制台调整的周期、分片与启停状态
     */
    default boolean isOverwrite() {
        return true;
    }

    /**
     * 声明跳过作业定义自动同步的运行环境（Profile）名称集合。
     *
     * <p>当宿主生效的 {@code activeProfiles} 与该集合存在交集时，Worker 仅登记处理器执行能力，不同步创建或更新作业定义。
     *
     * @return 需忽略定义同步的环境名集合，默认为空集
     */
    default Set<String> getIgnoreProfiles() {
        return Set.of();
    }

    /**
     * 使用全新的构建器组装并校验当前代码作业的不可变定义快照。
     *
     * @return 校验通过的作业定义快照
     * @throws IllegalArgumentException 未指定触发规则或分片、超时、标识等配置违反约束
     */
    default WindJobDefinition toJobDefinition() {
        WindJobDefinition.Builder builder = WindJobDefinition.builder(getName(), getName());
        configure(builder);
        return builder.build();
    }
}
