package com.wind.tianshu;

import org.jspecify.annotations.NullMarked;

import java.util.List;

/**
 * 数据流处理组合；不提供业务进度持久化或批次事务。
 *
 * @author wuxp
 * @since 2026-10-29
 */
@NullMarked
public final class WindDataflowJobHandlers {

    private WindDataflowJobHandlers() {
    }

    public static <P, T> WindJobHandler<P> singleBatch(WindDataflowJobHandler<P, T> handler) {
        return (parameters, execution) -> processBatch(handler, parameters, execution);
    }

    public static <P, T> WindJobHandler<P> streaming(WindDataflowJobHandler<P, T> handler) {
        return (parameters, execution) -> {
            while (processBatch(handler, parameters, execution)) {
                // 在每批之间检查停止请求。
            }
        };
    }

    private static <P, T> boolean processBatch(WindDataflowJobHandler<P, T> handler, P parameters, WindJobExecution execution) throws Exception {
        execution.checkActive();
        List<T> batch = handler.fetch(parameters, execution);
        if (batch.isEmpty()) {
            return false;
        }
        execution.checkActive();
        handler.process(parameters, batch, execution);
        return true;
    }
}
