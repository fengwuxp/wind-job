package com.wind.tianshu;

import com.wind.tianshu.spi.SchedulerStore;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.support.AdjustableClock;
import com.wind.tianshu.support.H2SchedulerStore;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.jdbc.Sql;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;
import org.springframework.transaction.PlatformTransactionManager;
import tools.jackson.databind.json.JsonMapper;

import javax.sql.DataSource;
import java.time.Instant;
import java.util.Map;

/**
 * 参照 Wind 的独立 tests 模块，统一最小 Spring 上下文、H2 和 SQL 初始化。
 * 不在测试方法外包事务，使并发线程与新存储实例能读到真实提交结果。
 *
 * @author wuxp
 * @since 2026-10-13
 */
@SpringJUnitConfig(AbstractJdbcTests.TestConfiguration.class)
@TestPropertySource("classpath:application-h2.properties")
@Sql({"classpath:jdbc-schema.sql", "classpath:jdbc-data.sql"})
abstract class AbstractJdbcTests {

    protected static final Instant NOW = Instant.parse("2026-10-13T00:00:00Z");

    protected static final HandlerCapability TEST_CAPABILITY = new HandlerCapability("test-v1", RecoveryMode.INCLUDING_UNCONFIRMED);

    @Autowired
    protected SchedulerStore store;

    @Autowired
    @Qualifier("secondSchedulerStore")
    protected SchedulerStore peer;

    @Autowired
    protected JdbcTemplate jdbc;

    @Autowired
    protected AdjustableClock clock;

    @Autowired
    protected JsonMapper mapper;

    @Autowired
    protected PlatformTransactionManager transactionManager;

    @BeforeEach
    void resetClock() {
        clock.set(NOW);
    }

    protected void declareTestHandler(String handlerKey) {
        store.declareHandler("billing", handlerKey, TEST_CAPABILITY);
    }

    protected Map<String, HandlerCapability> testHandler(String handlerKey) {
        return Map.of(handlerKey, TEST_CAPABILITY);
    }

    @Configuration(proxyBeanMethods = false)
    static class TestConfiguration {

        @Bean
        DataSource dataSource(Environment environment) {
            return new DriverManagerDataSource(environment.getRequiredProperty("spring.datasource.url"),
                    environment.getRequiredProperty("spring.datasource.username"), environment.getRequiredProperty("spring.datasource.password"));
        }

        @Bean
        JdbcTemplate jdbcTemplate(DataSource dataSource) {
            return new JdbcTemplate(dataSource);
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource dataSource) {
            return new DataSourceTransactionManager(dataSource);
        }

        @Bean
        AdjustableClock clock() {
            return new AdjustableClock(NOW);
        }

        @Bean
        JsonMapper jsonMapper() {
            return JsonMapper.builder().build();
        }

        @Bean
        @Primary
        SchedulerStore schedulerStore(JdbcTemplate jdbc, PlatformTransactionManager transactionManager,
                                      JsonMapper mapper, AdjustableClock clock) {
            return new H2SchedulerStore(jdbc, transactionManager, mapper, clock);
        }

        @Bean
        SchedulerStore secondSchedulerStore(JdbcTemplate jdbc, PlatformTransactionManager transactionManager,
                                            JsonMapper mapper, AdjustableClock clock) {
            return new H2SchedulerStore(jdbc, transactionManager, mapper, clock);
        }
    }
}
