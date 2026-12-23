package com.wind.tianshu;

import org.jspecify.annotations.NullMarked;

/**
 * 业务应用实现的任务处理器。
 * <p>
 * 同一实例会被不同分片并发调用，本次执行的状态应保存在局部变量中，不要放在共享字段里。
 * 框架不承诺业务恰好一次：重试、失效转移或重跑都可能让同一分片再次执行，业务需要自行保证幂等。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
@FunctionalInterface
public interface WindJobHandler {

    /**
     * 同步执行一个分片；返回前必须确认其中的异步操作已经结束。
     * <p>
     * 正常返回表示成功（运行已取消时记为取消）。抛出普通异常表示可重试的失败，
     * 抛出 {@link com.wind.tianshu.exception.WindJobNonRetryableException} 表示不再重试，
     * 抛出 {@link com.wind.tianshu.exception.WindJobCancelledException} 表示响应取消而退出。
     *
     * @param context 本次执行的分片信息与取消信号
     * @throws Exception 业务未正常完成；异常不能证明业务副作用没有发生
     */
    void execute(WindJobContext context) throws Exception;
}
