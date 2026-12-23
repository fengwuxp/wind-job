package com.wind.tianshu.server.service;

import com.wind.tianshu.server.store.Store;
import com.wind.tianshu.server.store.StoreSchema;
import org.h2.jdbcx.JdbcDataSource;
import tools.jackson.databind.json.JsonMapper;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 基于 H2 内存库的服务测试底座：可控时钟与 SQL 语句计数。
 */
final class TestScheduler {

    static final Instant START = Instant.parse("2026-12-23T10:00:00Z");

    final MutableClock clock = new MutableClock(START);

    final AtomicInteger statements = new AtomicInteger();

    final SchedulerSettings settings = new SchedulerSettings(Duration.ofSeconds(30), Duration.ofSeconds(10),
            Duration.ofSeconds(30), Duration.ofSeconds(30), Duration.ofSeconds(1), Duration.ofMinutes(5), 100);

    final Store store;

    final JobService jobs;

    final RunService runs;

    final ScheduleTrigger trigger;

    final WorkerService workers;

    final LeaseReaper reaper;

    TestScheduler() {
        JdbcDataSource h2 = new JdbcDataSource();
        h2.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        DataSource counting = countingStatements(h2);
        StoreSchema.initialize(counting);
        store = Store.create(counting, JsonMapper.builder().build());
        jobs = new JobService(store, clock);
        runs = new RunService(store, clock);
        trigger = new ScheduleTrigger(store, clock, settings);
        workers = new WorkerService(store, clock, settings);
        reaper = new LeaseReaper(store, clock, settings);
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

    static final class MutableClock extends Clock {

        private final AtomicReference<Instant> now;

        MutableClock(Instant start) {
            this.now = new AtomicReference<>(start);
        }

        void advance(Duration duration) {
            now.updateAndGet(current -> current.plus(duration));
        }

        void set(Instant instant) {
            now.set(instant);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now.get();
        }
    }
}
