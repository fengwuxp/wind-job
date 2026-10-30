package com.wind.tianshu;

import org.jspecify.annotations.NullMarked;

import java.util.List;

/**
 * 业务负责取数和处理，数据范围、幂等与已提交进度由业务保证。
 *
 * @param <P> 业务参数类型
 * @param <T> 批次记录类型
 * @author wuxp
 * @since 2026-10-29
 */
@NullMarked
public interface WindDataflowJobHandler<P, T> {

    /**
     * 获取一批数据，空集合表示本轮没有更多数据。
     */
    List<T> fetch(P parameters, WindJobExecution execution) throws Exception;

    /**
     * 处理获取的批次；异常不表示业务副作用已经回滚。
     */
    void process(P parameters, List<T> batch, WindJobExecution execution) throws Exception;
}
