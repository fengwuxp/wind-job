package com.wind.tianshu;

import org.jspecify.annotations.NullMarked;

import java.util.List;

/**
 * 数据流任务处理器：先抓取一批数据，再处理这一批。
 * <p>
 * 默认单批模式下，每次执行抓取并处理一批后结束，剩余数据留给下一次触发；
 * {@link #streaming()} 返回 {@code true} 时循环抓取，直到抓取结果为空或运行被取消。
 * 流式模式要求 {@link #process} 让已处理的数据不再被 {@link #fetch} 抓到，否则会无限循环。
 *
 * @param <T> 单条数据类型
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public interface WindDataflowJobHandler<T> extends WindJobHandler {

    /**
     * 抓取本分片的下一批数据。
     *
     * @param context 本次执行的分片信息与取消信号
     * @return 待处理数据；空列表表示本次执行没有更多数据
     * @throws Exception 抓取失败
     */
    List<T> fetch(WindJobContext context) throws Exception;

    /**
     * 处理一批数据。
     *
     * @param context 本次执行的分片信息与取消信号
     * @param items   {@link #fetch} 返回的非空数据
     * @throws Exception 处理失败
     */
    void process(WindJobContext context, List<T> items) throws Exception;

    /**
     * 是否循环抓取直到没有数据，对应 ElasticJob 的 streamingProcess。
     *
     * @return {@code true} 表示流式处理，{@code false} 表示每次执行只处理一批
     */
    default boolean streaming() {
        return false;
    }

    @Override
    default void execute(WindJobContext context) throws Exception {
        do {
            context.checkCancelled();
            List<T> items = fetch(context);
            if (items.isEmpty()) {
                return;
            }
            context.checkCancelled();
            process(context, items);
        } while (streaming());
    }
}
