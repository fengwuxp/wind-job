package com.wind.tianshu.server.service;

import com.wind.tianshu.server.spi.WindJobTriggerStrategy;
import com.wind.tianshu.server.spi.WindShardAllocationStrategy;
import com.wind.tianshu.server.store.Store;
import com.wind.tianshu.server.store.StoreSchema;
import org.h2.jdbcx.JdbcDataSource;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.json.JsonMapper;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 基于 H2 内存库的服务测试底座：可控时钟与 SQL 语句计数。
 */
final class TestScheduler {

    static final Instant START = Instant.parse("2026-12-23T10:00:00Z");

    final AtomicReference<Instant> clock = new AtomicReference<>(START);

    final AtomicInteger statements = new AtomicInteger();

    final JdbcOperations jdbc;

    final Store store;

    final Scheduler scheduler;

    TestScheduler() {
        JdbcDataSource h2 = new JdbcDataSource();
        h2.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        DataSource counting = countingStatements(h2);
        StoreSchema.initialize(counting);
        jdbc = new JdbcTemplate(counting);
        store = Store.create(counting, JsonMapper.builder().build());
        scheduler = replica();
    }

    Scheduler replica() {
        return replica(SchedulerSettings.defaults());
    }

    Scheduler replica(SchedulerSettings settings) {
        return Scheduler.create(store, clock::get, settings,
                WindJobTriggerStrategy.withDefaults(),
                WindShardAllocationStrategy.fairLoad());
    }

    /**
     * 统计经由该数据源准备的 SQL 语句数；批量执行只计一次。
     */
    private DataSource countingStatements(DataSource target) {
        return (DataSource) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{DataSource.class},
                (proxy, method, args) -> {
                    Object result = invoke(method, target, args);
                    if (result instanceof Connection connection) {
                        return Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Connection.class},
                                (p, m, a) -> {
                                    if (m.getName().equals("prepareStatement") || m.getName().equals("createStatement")) {
                                        statements.incrementAndGet();
                                    }
                                    return invoke(m, connection, a);
                                });
                    }
                    return result;
                });
    }

    private static Object invoke(Method method, Object target, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }
}
