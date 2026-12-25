package com.wind.job.server.clock;

import com.wind.job.server.store.JdbcSqlDialect;
import org.jspecify.annotations.NullMarked;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 用数据库时间校准本进程单调计时器。读时钟不会访问数据库，后台校准与并发读取互不阻塞。
 * 校准发生小幅回拨时保留已发布的最大时间，直到新基准追上它。
 */
@NullMarked
public final class DbCalibratedClock implements WindAuthoritativeClock {

    private final DataSource dataSource;

    private final JdbcSqlDialect dialect;

    private final AtomicLong published = new AtomicLong(Long.MIN_VALUE);

    private volatile Sample sample;

    /**
     * 启动前取得首个数据库样本。校准失败时拒绝以本机时间启动调度。
     *
     * @param dataSource 调度数据源
     * @param dialect 与数据源匹配的方言
     * @throws IllegalStateException 未能取得数据库时间
     */
    public DbCalibratedClock(DataSource dataSource, JdbcSqlDialect dialect) {
        this.dataSource = dataSource;
        this.dialect = dialect;
        this.sample = readSample();
    }

    @Override
    public Instant now() {
        Sample current = sample;
        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - current.nanoTime());
        return Instant.ofEpochMilli(published.accumulateAndGet(current.epochMillis() + elapsed, Math::max));
    }

    /**
     * 由调度循环定期调用，校准失败时保留上个有效样本。
     *
     * @throws IllegalStateException 未能取得数据库时间
     */
    public synchronized void recalibrate() {
        sample = readSample();
    }

    /**
     * 返回最近一次成功校准查询的数据库往返耗时，供运行指标采样读取。
     *
     * @return 最近一次校准 SQL 执行的往返毫秒数
     */
    public long lastCalibrationRttMillis() {
        return sample.rttMillis();
    }

    private Sample readSample() {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(dialect.currentTimeMillisSql())) {
            long started = System.nanoTime();
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new IllegalStateException("数据库未返回时间");
                }
                long millis = result.getLong(1);
                if (result.wasNull()) {
                    throw new IllegalStateException("数据库时间为空");
                }
                // 以查询往返中点估计数据库采样时刻，排除获取连接所花的时间。
                long elapsedNanos = Math.max(0L, System.nanoTime() - started);
                long midpoint = started + elapsedNanos / 2;
                return new Sample(millis, midpoint, TimeUnit.NANOSECONDS.toMillis(elapsedNanos));
            }
        } catch (SQLException e) {
            throw new IllegalStateException("数据库时钟校准失败", e);
        }
    }

    /**
     * 一次校准的纪元毫秒数、对应的本进程单调计时读数及查询往返耗时，三者必须同时发布。
     */
    private record Sample(long epochMillis, long nanoTime, long rttMillis) {
    }
}
