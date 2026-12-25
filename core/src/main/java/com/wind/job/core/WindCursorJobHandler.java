package com.wind.job.core;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.List;

/**
 * 组合“游标分批取数”与“单批业务消费”的流式批处理任务处理器。
 *
 * <p>核心职责与执行不变量：
 * <ul>
 *   <li>通过接口组合继承 {@link WindJobHandler} 与 {@link WindJobCursorReader}，封装“读取 → 判空 → 消费 → 推进游标 → 检查停止信号”的标准循环骨架；</li>
 *   <li><b>游标局部隔离</b>：游标仅保存在单次分片执行的局部变量中，不同分片并发执行互不干扰；分片失败重试或重跑时从 {@code cursor = null} 重新开始，
 *       因此 {@link #next(WindJobContext, Object)} 通常应查询“尚未处理完成”的数据集或由 {@link #consume(WindJobContext, List)} 保证消费幂等；</li>
 *   <li><b>批次边界协作停止</b>：空批（{@code items.isEmpty()}）不触发 {@link #consume} 直接结束；末批（{@code nextCursor == null}）消费完成后立即结束；
 *       中间批次在下一轮拉取前检查 {@link WindJobContext#isStopRequested()} 协作退出；需代码自动同步定义时可同时实现 {@link WindJob}。</li>
 * </ul>
 *
 * @param <T> 批次数据元素类型
 * @param <C> 游标状态类型
 */
@NullMarked
public interface WindCursorJobHandler<T, C> extends WindJobHandler, WindJobCursorReader<T, C> {

    /**
     * 按批次循环读取并消费当前分片数据，直至返回空批、末批无后续游标或收到协作停止信号。
     *
     * @param context 当前分片执行上下文
     * @throws Exception 读取或消费任一环节抛出异常时立即中断循环并向上传播
     */
    @Override
    default void execute(WindJobContext context) throws Exception {
        @Nullable C cursor = null;
        while (!context.isStopRequested()) {
            WindJobCursor<T, C> batch = next(context, cursor);
            List<T> items = batch.items();
            if (items.isEmpty()) {
                return;
            }
            consume(context, items);
            cursor = batch.nextCursor();
            if (cursor == null) {
                return;
            }
        }
    }

    /**
     * 同步消费一批非空业务数据。
     *
     * <p>只有当前批次成功返回后，框架才会推进游标并发起下一批拉取；若单批内部包含长耗时逐条远程调用，
     * 可在内部循环中按需检查 {@link WindJobContext#isStopRequested()} 提前收口。
     *
     * @param context 当前分片执行上下文与协作停止信号
     * @param items   当前批次的非空只读数据列表
     * @throws Exception 消费失败时抛出，终止当前分片本次尝试
     */
    void consume(WindJobContext context, List<T> items) throws Exception;
}
