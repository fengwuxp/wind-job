package com.wind.tianshu.client;

import com.wind.tianshu.core.WindJobContext;
import org.jspecify.annotations.NullMarked;

/**
 * Worker 侧分片执行环绕拦截器扩展点（用于统一注入链路追踪、租户上下文、监控计时或资源清理）。
 *
 * <p>职责与并发约束：
 * <ul>
 *   <li>按在 {@link WindJobWorker.Builder#interceptor(WindJobExecutionInterceptor)} 中的注册顺序外层到内层环绕单次分片执行（位于内置日志采集拦截器之后）；</li>
 *   <li>同一拦截器实例会被多个分片线程并发调用，严禁在成员变量中保存分片状态或跨线程缓存 {@link Chain}；</li>
 *   <li>拦截器抛出的任何 {@link Throwable} 均与业务处理器异常采用同一收口规则（{@link Error} 与 {@code WindJobNonRetryableException} 不可重试）。</li>
 * </ul>
 */
@NullMarked
@FunctionalInterface
public interface WindJobExecutionInterceptor {

    /**
     * 在当前业务执行线程同步环绕后续拦截器与目标处理器。
     *
     * @param context 当前分片执行的只读业务上下文
     * @param chain   当前调用独占的后续执行链，正常放行时必须在当前线程同步调用一次 {@link Chain#proceed()}
     * @throws Exception 拦截前置检查、下游业务处理或后置收尾失败时抛出
     */
    void intercept(WindJobContext context, Chain chain) throws Exception;

    /**
     * 单次分片调用独占的后续执行链句柄，末端触发目标 {@code WindJobHandler#execute}。
     */
    @FunctionalInterface
    interface Chain {

        /**
         * 同步推进至下一个拦截器或末端业务处理器。
         *
         * @throws Exception 下游拦截器或业务处理器抛出的异常
         */
        void proceed() throws Exception;
    }
}
