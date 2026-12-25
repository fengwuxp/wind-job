package com.wind.job.core;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * 面向分片批处理的无状态游标分批数据读取器。
 *
 * <p>核心职责与契约边界：
 * <ul>
 *   <li><b>读消职责解耦</b>：将“按游标分批读取待处理数据”从“批次消费与调度执行生命周期”中独立剥离，
 *       既可作为独立的函数式读取组件直接单测或跨处理器复用，也可通过 {@link WindCursorJobHandler} 接口组合构成完整的流式批处理任务；</li>
 *   <li><b>并发无状态</b>：同一读取器实例会被同一运行的不同分片并发调用，严禁在成员变量中缓存游标或分片状态，游标仅通过参数传入与返回值推进；</li>
 *   <li><b>游标形态无关</b>：主键位点（Keyset，如 {@code Long}）、搜索引擎翻页令牌（{@code String}）或页码（{@code Integer}）均统一表达为游标类型 {@code C}；</li>
 *   <li><b>非受检异常契约</b>：方法不声明受检异常，便于 Lambda 组合与独立调用；读取期抛出的运行时异常由 Worker 运行时统一捕获并按作业重试策略裁决（{@code WindJobNonRetryableException} 与 {@link Error} 不重试）。</li>
 * </ul>
 *
 * @param <T> 批次业务数据元素类型
 * @param <C> 游标状态类型（如主键 ID、翻页 Token 或页码）
 */
@NullMarked
@FunctionalInterface
public interface WindJobCursorReader<T, C> {

    /**
     * 在当前逻辑分片范围内读取下一批待处理数据。
     *
     * @param context 当前分片只读执行上下文（可读取分片序号、分片映射参数、业务时间窗基准 {@code scheduledAt} 及运行参数）
     * @param cursor  上一批返回的推进游标；当前分片首次读取（含失败重试、重跑从头开始）时固定传入 {@code null}
     * @return 包含本批数据快照与下一游标的 {@link WindJobCursor}（可通过 {@link WindJobCursor#ofPage}、{@link WindJobCursor#empty} 或 {@link WindJobCursor#last} 构造）
     */
    WindJobCursor<T, C> next(WindJobContext context, @Nullable C cursor);
}
