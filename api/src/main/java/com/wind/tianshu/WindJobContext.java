package com.wind.tianshu;

import com.wind.tianshu.exception.WindJobCancelledException;
import org.jspecify.annotations.NullMarked;

import java.time.Instant;

/**
 * 一次分片执行的上下文，由 Worker 创建并传给处理器。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public interface WindJobContext {

    /**
     * @return 任务名称
     */
    String jobName();

    /**
     * @return 运行标识，同一次触发的所有分片相同
     */
    String runId();

    /**
     * 计划触发时刻。手动触发为受理时刻；补跑时是原计划时刻，可用于推导业务日期。
     *
     * @return 计划触发时刻
     */
    Instant scheduledTime();

    /**
     * @return 分片序号，从 0 开始
     */
    int shardIndex();

    /**
     * @return 分片总数；普通任务为 1
     */
    int shardTotal();

    /**
     * @return 本分片的分片参数；未配置时为空串
     */
    String shardParameter();

    /**
     * @return 任务参数；未配置时为空串
     */
    String jobParameter();

    /**
     * @return 本分片的执行序号，首次为 1，每次重新领取加 1
     */
    int attempt();

    /**
     * 运行是否已请求取消或执行已超时。处理器应在安全点检查并尽快退出。
     *
     * @return 已请求停止时为 {@code true}
     */
    boolean isCancelled();

    /**
     * 已请求停止时抛出 {@link WindJobCancelledException}，便于在循环中协作退出。
     *
     * @throws WindJobCancelledException 已请求停止
     */
    default void checkCancelled() {
        if (isCancelled()) {
            throw new WindJobCancelledException();
        }
    }
}
