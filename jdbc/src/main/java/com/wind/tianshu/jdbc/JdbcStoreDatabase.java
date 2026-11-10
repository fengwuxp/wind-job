package com.wind.tianshu.jdbc;

import com.wind.tianshu.model.JobKey;
import org.jspecify.annotations.NullMarked;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Instant;
import java.util.function.Supplier;

/**
 * JDBC 适配内部的事务、权威取时和资源边界；不作为 core 或应用的扩展 SPI。
 *
 * @author wuxp
 * @since 2026-11-10
 */
@NullMarked
interface JdbcStoreDatabase extends AutoCloseable {

    JdbcTemplate jdbc();

    <T> T atomic(Supplier<T> action);

    Instant now();

    /** 仅用于候选发现；不能作为等待行锁之后的授权时间。 */
    default Instant candidateTime() {
        return now();
    }

    /** 内嵌实现已由独占串行门覆盖；共享实现须锁定当前任务行。 */
    default void lockJob(JobKey key) {
    }

    /** 实例观察与任务授权分属不同聚合。 */
    default void lockWorker(String application, String workerId) {
    }

    default boolean shared() {
        return false;
    }

    @Override
    void close();

    /** 乐观预选与已提交回执不一致时，整笔回滚后从新事务重新定位；不在旧锁集合上补锁。 */
    final class RetryTransaction extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }
}
