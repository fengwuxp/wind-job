package com.wind.tianshu.jdbc;

import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.JobKey;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.JdbcTransactionObjectSupport;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Supplier;

/**
 * 每次外部调用通过 REQUIRES_NEW 独立提交，挂起宿主事务与同步；内部查询复用同一连接。
 * JdbcTemplate 与事务管理器使用同一真实 DataSource，锁只由数据库承担。
 * 生命周期读锁允许本实例并发，只在关闭时等待在途事务；不接管外部连接池。
 *
 * @author wuxp
 * @since 2026-11-10
 */
@NullMarked
final class SharedJdbcDatabase implements JdbcStoreDatabase {

    private final boolean h2;

    private final ThreadLocal<Transaction> current = new ThreadLocal<>();

    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock(true);

    private final JdbcTemplate jdbc;

    private final TransactionTemplate transactions;

    private boolean closed;

    SharedJdbcDatabase(DataSource source) {
        while (source instanceof TransactionAwareDataSourceProxy proxy) {
            DataSource target = proxy.getTargetDataSource();
            if (target == null) {
                throw new IllegalArgumentException("事务感知数据源尚未设置实际数据源");
            }
            source = target;
        }
        try (Connection connection = source.getConnection()) {
            String product = connection.getMetaData().getDatabaseProductName();
            h2 = "H2".equals(product);
            if (!h2 && !"MySQL".equals(product)) {
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "共享存储数据库类型不受支持");
            }
            if (h2) {
                try (var statement = connection.createStatement();
                     var rows = statement.executeQuery("SELECT SETTING_VALUE FROM INFORMATION_SCHEMA.SETTINGS WHERE SETTING_NAME='MODE'")) {
                    if (!rows.next() || !"MySQL".equals(rows.getString(1))) {
                        throw new SchedulerException(SchedulerError.UNAVAILABLE, "共享存储 H2 验证需要 MySQL 模式的语句时间语义");
                    }
                }
            }
            try (var statement = connection.createStatement();
                 var rows = statement.executeQuery("SELECT schema_version FROM t_tianshu_shared_schema WHERE id=1")) {
                if (!rows.next() || rows.getInt(1) != 1) {
                    throw new SchedulerException(SchedulerError.UNAVAILABLE, "共享存储版本不受支持或初始化未完成");
                }
            }
        } catch (SQLException failure) {
            throw unavailable(failure);
        }
        jdbc = new JdbcTemplate(source);
        transactions = new TransactionTemplate(new GuardedTransactionManager(source));
        transactions.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        transactions.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    @Override
    public JdbcTemplate jdbc() {
        return jdbc;
    }

    @Override
    public boolean shared() {
        return true;
    }

    @Override
    public <T> T atomic(Supplier<T> action) {
        if (current.get() != null) {
            return action.get();
        }
        lifecycle.readLock().lock();
        try {
            if (closed) {
                throw new SchedulerException(SchedulerError.UNAVAILABLE, "共享存储实例已关闭");
            }
            for (int attempt = 0; attempt < 2; attempt++) {
                try {
                    return transactions.execute(status -> {
                        current.set(new Transaction());
                        try {
                            return action.get();
                        } finally {
                            current.remove();
                        }
                    });
                } catch (DuplicateKeyException | RetryTransaction collision) {
                    if (attempt == 1) {
                        throw unavailable(collision);
                    }
                    // 仅 execute 已完成整笔回滚才传播该异常；新事务重读胜者回执。
                    // 回滚或提交本身失败会走 TransactionException，不自动重放。
                } catch (DataAccessException | TransactionException failure) {
                    throw unavailable(failure);
                }
            }
            throw new IllegalStateException("事务重放未收敛");
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    @Override
    public void lockJob(JobKey key) {
        jdbc.queryForList("SELECT version FROM t_tianshu_job WHERE application=? AND job_name=? FOR UPDATE", Long.class,
                JdbcValueCodec.identity(key.application()), JdbcValueCodec.identity(key.name()));
    }

    @Override
    public void lockWorker(String application, String workerId) {
        jdbc.queryForList("SELECT observed_second FROM t_tianshu_worker WHERE application=? AND worker_id=? FOR UPDATE", Long.class,
                JdbcValueCodec.identity(application), JdbcValueCodec.identity(workerId, 512));
    }

    @Override
    public Instant now() {
        Transaction transaction = transaction();
        if (transaction.sample == null) {
            transaction.sample = candidateTime();
        }
        return transaction.sample;
    }

    @Override
    public Instant candidateTime() {
        if (h2) {
            return jdbc.queryForObject("SELECT CURRENT_TIMESTAMP(6)", OffsetDateTime.class).toInstant();
        }
        return jdbc.queryForObject("SELECT UTC_TIMESTAMP(6)", LocalDateTime.class).toInstant(ZoneOffset.UTC);
    }

    private Transaction transaction() {
        Transaction transaction = current.get();
        if (transaction == null) {
            throw new IllegalStateException("关系操作必须处于独立调度事务中");
        }
        return transaction;
    }

    @Override
    public void close() {
        lifecycle.writeLock().lock();
        try {
            closed = true;
        } finally {
            lifecycle.writeLock().unlock();
        }
    }

    private static SchedulerException unavailable(Throwable failure) {
        return new SchedulerException(SchedulerError.UNAVAILABLE, "共享存储操作未确认，请以原请求核对", failure);
    }

    /**
     * 保留 Spring 的事务传播与正常清理；提交或回滚失败的连接不得通过恢复 autoCommit 隐式提交。
     * 失败清理只解绑并终止连接，原始异常继续向外传播，外层事务仍由 Spring 正常恢复。
     */
    private static final class GuardedTransactionManager extends DataSourceTransactionManager {

        private static final long serialVersionUID = 1L;

        private final Map<Object, Throwable> failedCompletions = new ConcurrentHashMap<>();

        private GuardedTransactionManager(DataSource source) {
            super(source);
        }

        @Override
        protected void doCommit(DefaultTransactionStatus status) {
            try {
                super.doCommit(status);
            } catch (RuntimeException | Error failure) {
                failedCompletions.put(status.getTransaction(), failure);
                throw failure;
            }
        }

        @Override
        protected void doRollback(DefaultTransactionStatus status) {
            try {
                super.doRollback(status);
            } catch (RuntimeException | Error failure) {
                failedCompletions.put(status.getTransaction(), failure);
                throw failure;
            }
        }

        @Override
        protected void doCleanupAfterCompletion(Object transaction) {
            Throwable failure = failedCompletions.remove(transaction);
            if (failure == null) {
                super.doCleanupAfterCompletion(transaction);
                return;
            }
            var holder = ((JdbcTransactionObjectSupport) transaction).getConnectionHolder();
            try {
                // 本管理器仅开启 REQUIRES_NEW；不触碰已挂起的调用方资源。
                if (TransactionSynchronizationManager.getResource(obtainDataSource()) == holder) {
                    TransactionSynchronizationManager.unbindResource(obtainDataSource());
                }
            } catch (Throwable cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            Connection connection = holder.getConnection();
            try {
                connection.abort(Runnable::run);
            } catch (Throwable abortFailure) {
                failure.addSuppressed(abortFailure);
            }
            try {
                // 某些驱动的 abort 不执行任何动作，仍须关闭；失败也不能再设置 autoCommit=true。
                connection.close();
            } catch (Throwable closeFailure) {
                failure.addSuppressed(closeFailure);
            } finally {
                holder.clear();
            }
        }
    }

    private static final class Transaction {
        private @Nullable Instant sample;
    }
}
