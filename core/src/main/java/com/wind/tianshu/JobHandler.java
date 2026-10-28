package com.wind.tianshu;

import com.wind.tianshu.model.JobContext;
import org.jspecify.annotations.NullMarked;

/**
 * 业务应用实现的工作处理能力。单个实例可能被并发调用，不应在共享字段保存本次执行状态。
 *
 * @param <P> 本地绑定声明的参数类型，由 Worker 在调用前解码完整工作输入
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
@FunctionalInterface
public interface JobHandler<P> {

    /**
     * 同步完成一个工作单元；异步操作必须在返回前确认结束。
     * 正常返回表示工作完成，抛异常不证明业务副作用未发生；框架不承诺外部操作恰好一次。
     *
     * @param parameters 本工作单元的业务输入
     * @param context 本次执行事实
     * @throws Exception 业务未正常完成；Worker 根据明确契约保留失败或结果未确认的事实
     */
    void execute(P parameters, JobContext context) throws Exception;
}
