package com.wind.tianshu.core;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * 面向分片批处理的游标增量取数接口。
 *
 * <p>职责与隔离设计：
 * <ul>
 *   <li>将“按游标分批读取数据”从“任务消费与调度生命周期”中独立解耦，既可作为独立查询组件单测或复用，
 *       也可通过 {@link WindCursorJobHandler} 接口组合为完整的流式分批任务处理器；</li>
 *   <li>不限定分页技术形态：主键位点（Keyset，如 {@code Long}）、搜索引擎翻页令牌（{@code String}）或页码（{@code Integer}）均统一表达为游标类型 {@code C}。</li>
 * </ul>
 *
 * @param <T> 批次数据元素类型
 * @param <C> 游标状态类型（如主键 ID、翻页 Token 或页码）
 */
@NullMarked
@FunctionalInterface
public interface WindCursorFetcher<T, C> {

    /**
     * 在当前分片范围内拉取下一批待处理数据。
     *
     * @param context 当前分片执行上下文（可读取分片序号、分片参数及业务时间窗基准）
     * @param cursor  上一批返回的推进游标；当前分片首次拉取时固定传入 {@code null}
     * @return 包含本批数据及下一游标的 {@link WindJobCursor}（可通过 {@code WindJobCursor.ofPage} / {@code empty} / {@code last} 构造）
     * @throws Exception 数据拉取失败时抛出，将终止当前分片本次尝试并按重试策略裁决
     */
    WindJobCursor<T, C> next(WindJobContext context, @Nullable C cursor) throws Exception;
}
