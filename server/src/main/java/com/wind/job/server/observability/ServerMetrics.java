package com.wind.job.server.observability;

import com.wind.job.core.enums.AttemptStatus;
import com.wind.job.core.enums.JobRunStatus;
import com.wind.job.core.enums.TriggerType;
import com.wind.job.server.clock.DbCalibratedClock;
import com.wind.job.server.clock.WindAuthoritativeClock;
import com.wind.job.server.store.ShardRepository.DueBacklog;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import javax.sql.DataSource;
import java.util.EnumMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

/**
 * 单个 Server 副本的内存运行指标注册表，负责聚合低基数生命周期计数并输出 Prometheus Text 0.0.4 格式文本。
 *
 * <p>设计不变量：
 * <ul>
 *   <li>严禁将 {@code appCode}、{@code jobCode}、{@code runId}、{@code workerId} 等无界业务标识放入标签，仅使用固定枚举标签；</li>
 *   <li>所有业务状态变更计数仅在数据库事务提交后递增，保证回滚事务不污染运行指标；</li>
 *   <li>实时水位（HTTP 在途请求、挂起长轮询数、数据库校时往返耗时、HikariCP 连接池状态）在抓取时无锁读取。</li>
 * </ul>
 */
@NullMarked
public final class ServerMetrics {

    private static final long BACKLOG_CACHE_NANOS = TimeUnit.SECONDS.toNanos(1);

    private final @Nullable WindAuthoritativeClock clock;
    private final @Nullable DbCalibratedClock calibratedClock;
    private final EnumMap<TriggerType, LongAdder> runsStarted = new EnumMap<>(TriggerType.class);
    private final EnumMap<JobRunStatus, LongAdder> runsCompleted = new EnumMap<>(JobRunStatus.class);
    private final EnumMap<AttemptStatus, LongAdder> attemptsCompleted = new EnumMap<>(AttemptStatus.class);
    private final EnumMap<LoopName, LongAdder> loopFailures = new EnumMap<>(LoopName.class);
    private final EnumMap<RejectReason, LongAdder> httpRejected = new EnumMap<>(RejectReason.class);
    private final EnumMap<AlertOutcome, LongAdder> alerts = new EnumMap<>(AlertOutcome.class);
    private final LongAdder historyPurgedRuns = new LongAdder();
    private final LongAdder historyPurgedAudits = new LongAdder();
    private volatile @Nullable Supplier<DueBacklog> backlogSupplier;
    private volatile @Nullable CachedBacklog cachedBacklog;

    /**
     * 创建不绑定数据库校准时钟的指标注册表（适用于使用虚拟测试时钟的场景）。
     */
    public ServerMetrics() {
        this(null);
    }

    /**
     * 创建指标注册表，若权威时钟为 {@link DbCalibratedClock} 则自动采集校准查询往返耗时指标。
     *
     * @param clock 当前副本使用的权威时钟，可空
     */
    public ServerMetrics(@Nullable WindAuthoritativeClock clock) {
        this.clock = clock;
        this.calibratedClock = clock instanceof DbCalibratedClock calibrated ? calibrated : null;
        for (TriggerType type : TriggerType.values()) {
            runsStarted.put(type, new LongAdder());
        }
        for (JobRunStatus status : JobRunStatus.values()) {
            if (status != JobRunStatus.RUNNING) {
                runsCompleted.put(status, new LongAdder());
            }
        }
        for (AttemptStatus status : AttemptStatus.values()) {
            if (status != AttemptStatus.RUNNING) {
                attemptsCompleted.put(status, new LongAdder());
            }
        }
        for (LoopName loop : LoopName.values()) {
            loopFailures.put(loop, new LongAdder());
        }
        for (RejectReason reason : RejectReason.values()) {
            httpRejected.put(reason, new LongAdder());
        }
        for (AlertOutcome outcome : AlertOutcome.values()) {
            alerts.put(outcome, new LongAdder());
        }
    }

    public void recordRunStarted(TriggerType triggerType) {
        runsStarted.get(triggerType).increment();
    }

    public void recordRunCompleted(JobRunStatus status) {
        LongAdder counter = runsCompleted.get(status);
        if (counter != null) {
            counter.increment();
        }
    }

    public void recordAttemptCompleted(AttemptStatus status) {
        recordAttemptsCompleted(status, 1L);
    }

    public void recordAttemptsCompleted(AttemptStatus status, long delta) {
        if (delta <= 0) {
            return;
        }
        LongAdder counter = attemptsCompleted.get(status);
        if (counter != null) {
            counter.add(delta);
        }
    }

    public void recordHistoryPurgedRuns(long delta) {
        if (delta > 0) {
            historyPurgedRuns.add(delta);
        }
    }

    public void recordHistoryPurgedAudits(long delta) {
        if (delta > 0) {
            historyPurgedAudits.add(delta);
        }
    }

    public void recordLoopFailure(LoopName loop) {
        loopFailures.get(loop).increment();
    }

    public void recordHttpRejected(RejectReason reason) {
        httpRejected.get(reason).increment();
    }

    public void recordAlertOutcome(AlertOutcome outcome) {
        alerts.get(outcome).increment();
    }

    public long runsStarted(TriggerType triggerType) {
        return runsStarted.get(triggerType).sum();
    }

    public long runsCompleted(JobRunStatus status) {
        LongAdder counter = runsCompleted.get(status);
        return counter == null ? 0L : counter.sum();
    }

    public long attemptsCompleted(AttemptStatus status) {
        LongAdder counter = attemptsCompleted.get(status);
        return counter == null ? 0L : counter.sum();
    }

    public long historyPurgedRuns() {
        return historyPurgedRuns.sum();
    }

    public long historyPurgedAudits() {
        return historyPurgedAudits.sum();
    }

    public long loopFailures(LoopName loop) {
        return loopFailures.get(loop).sum();
    }

    public long httpRejected(RejectReason reason) {
        return httpRejected.get(reason).sum();
    }

    public long alerts(AlertOutcome outcome) {
        return alerts.get(outcome).sum();
    }

    /**
     * 绑定集群待领分片积压快照提供方，抓取时带限频缓存读取以避免高频抓取压垮数据库。
     *
     * @param supplier 低基数积压快照提供方
     */
    public void bindBacklogSupplier(Supplier<DueBacklog> supplier) {
        this.backlogSupplier = supplier;
    }

    /**
     * 按 Prometheus Text Exposition Format 0.0.4 渲染本副本当前的计数器与实时水位。
     *
     * @param dataSource       本副本使用的调度数据源（为 {@link HikariDataSource} 时输出连接池指标）
     * @param parkedPolls      当前挂起等待的长轮询请求数
     * @param inflightRequests 当前持有执行信号量的 HTTP 请求数
     * @return UTF-8 文本格式的 Prometheus 指标载荷
     */
    public String renderPrometheus(DataSource dataSource, int parkedPolls, int inflightRequests) {
        StringBuilder out = new StringBuilder(2048);

        appendHeader(out, "wind_job_runs_started_total", "counter",
                "Total number of job runs created by trigger type.");
        for (TriggerType type : TriggerType.values()) {
            appendLabeledSample(out, "wind_job_runs_started_total", "trigger_type", type.name(),
                    runsStarted.get(type).sum());
        }

        appendHeader(out, "wind_job_runs_completed_total", "counter",
                "Total number of job runs reaching a terminal status.");
        runsCompleted.forEach((status, adder) ->
                appendLabeledSample(out, "wind_job_runs_completed_total", "status", status.name(), adder.sum()));

        appendHeader(out, "wind_job_attempts_completed_total", "counter",
                "Total number of shard task attempts reaching a terminal status.");
        attemptsCompleted.forEach((status, adder) ->
                appendLabeledSample(out, "wind_job_attempts_completed_total", "status", status.name(), adder.sum()));

        appendHeader(out, "wind_job_history_purged_runs_total", "counter",
                "Total number of expired terminal job runs purged.");
        appendSample(out, "wind_job_history_purged_runs_total", historyPurgedRuns.sum());

        appendHeader(out, "wind_job_history_purged_audits_total", "counter",
                "Total number of expired operation audit records purged.");
        appendSample(out, "wind_job_history_purged_audits_total", historyPurgedAudits.sum());

        appendHeader(out, "wind_job_loop_failures_total", "counter",
                "Total number of uncaught background scheduling loop failures.");
        loopFailures.forEach((loop, adder) ->
                appendLabeledSample(out, "wind_job_loop_failures_total", "loop", loop.label(), adder.sum()));

        appendHeader(out, "wind_job_http_rejected_requests_total", "counter",
                "Total number of HTTP requests rejected due to overload, shutdown, payload limit, or unauthorized credentials.");
        httpRejected.forEach((reason, adder) ->
                appendLabeledSample(out, "wind_job_http_rejected_requests_total", "reason", reason.name(), adder.sum()));

        appendHeader(out, "wind_job_alerts_total", "counter",
                "Total number of terminal failure alert notifications by delivery outcome.");
        alerts.forEach((outcome, adder) ->
                appendLabeledSample(out, "wind_job_alerts_total", "outcome", outcome.label(), adder.sum()));

        appendHeader(out, "wind_job_http_inflight_requests", "gauge",
                "Current number of HTTP requests holding an execution permit on this server replica.");
        appendSample(out, "wind_job_http_inflight_requests", Math.max(0, inflightRequests));

        appendHeader(out, "wind_job_long_poll_parked", "gauge",
                "Current number of parked worker long-poll requests on this server replica.");
        appendSample(out, "wind_job_long_poll_parked", Math.max(0, parkedPolls));

        DueBacklog backlog = sampleBacklog();
        appendHeader(out, "wind_job_pending_due_shards", "gauge",
                "Current number of due pending shards awaiting worker claim across the cluster.");
        appendSample(out, "wind_job_pending_due_shards", backlog.dueShards());

        appendHeader(out, "wind_job_oldest_pending_lag_millis", "gauge",
                "Age in milliseconds of the oldest due pending shard awaiting worker claim.");
        appendSample(out, "wind_job_oldest_pending_lag_millis", backlog.oldestLagMillis());

        if (calibratedClock != null) {
            appendHeader(out, "wind_job_clock_calibration_rtt_millis", "gauge",
                    "Database round-trip latency in milliseconds of the latest authoritative clock calibration.");
            appendSample(out, "wind_job_clock_calibration_rtt_millis", calibratedClock.lastCalibrationRttMillis());
        }

        if (dataSource instanceof HikariDataSource hikari) {
            HikariPoolMXBean pool = hikari.getHikariPoolMXBean();
            int active = pool == null ? 0 : pool.getActiveConnections();
            int idle = pool == null ? 0 : pool.getIdleConnections();
            int pending = pool == null ? 0 : pool.getThreadsAwaitingConnection();
            appendHeader(out, "wind_job_db_connections", "gauge",
                    "Current JDBC connection pool state on this server replica.");
            appendLabeledSample(out, "wind_job_db_connections", "state", "active", active);
            appendLabeledSample(out, "wind_job_db_connections", "state", "idle", idle);
            appendLabeledSample(out, "wind_job_db_connections", "state", "pending", pending);
            appendLabeledSample(out, "wind_job_db_connections", "state", "max", hikari.getMaximumPoolSize());
        }

        return out.toString();
    }

    private DueBacklog sampleBacklog() {
        Supplier<DueBacklog> supplier = backlogSupplier;
        if (supplier == null) {
            return DueBacklog.EMPTY;
        }
        long revision = sumMap(runsStarted) + sumMap(runsCompleted) + sumMap(attemptsCompleted);
        long clockSecond = clock == null ? 0L : clock.now().toEpochMilli() / 1000L;
        long nowNanos = System.nanoTime();
        CachedBacklog current = cachedBacklog;
        if (current != null && current.revision == revision && current.clockSecond == clockSecond
                && nowNanos - current.sampledAtNanos < BACKLOG_CACHE_NANOS) {
            return current.backlog;
        }
        try {
            DueBacklog fresh = supplier.get();
            cachedBacklog = new CachedBacklog(revision, clockSecond, nowNanos, fresh);
            return fresh;
        } catch (RuntimeException ex) {
            return current == null ? DueBacklog.EMPTY : current.backlog;
        }
    }

    private static long sumMap(EnumMap<?, LongAdder> map) {
        long sum = 0L;
        for (LongAdder adder : map.values()) {
            sum += adder.sum();
        }
        return sum;
    }

    private record CachedBacklog(long revision, long clockSecond, long sampledAtNanos, DueBacklog backlog) {
    }

    private static void appendHeader(StringBuilder out, String metric, String type, String help) {
        out.append("# HELP ").append(metric).append(' ').append(help).append('\n');
        out.append("# TYPE ").append(metric).append(' ').append(type).append('\n');
    }

    private static void appendSample(StringBuilder out, String metric, long value) {
        out.append(metric).append(' ').append(value).append('\n');
    }

    private static void appendLabeledSample(StringBuilder out, String metric, String labelKey,
                                            String labelValue, long value) {
        out.append(metric).append('{').append(labelKey).append("=\"").append(labelValue).append("\"} ")
                .append(value).append('\n');
    }

    /**
     * 服务端后台周期任务固定名称枚举。
     */
    public enum LoopName {
        CLOCK_CALIBRATION("clock_calibration"),
        TRIGGER_SCAN("trigger_scan"),
        LEASE_REAPER("lease_reaper"),
        READINESS_PROBE("readiness_probe"),
        HISTORY_PURGE("history_purge");

        private final String label;

        LoopName(String label) {
            this.label = label;
        }

        public String label() {
            return label;
        }
    }

    /**
     * HTTP 请求在传输层或鉴权层被拒绝的固定原因枚举。
     */
    public enum RejectReason {
        SERVER_BUSY,
        UNAVAILABLE,
        PAYLOAD_TOO_LARGE,
        UNAUTHORIZED
    }

    /**
     * 异常终态异步告警投递结果枚举。
     */
    public enum AlertOutcome {
        SENT("sent"),
        FAILED("failed"),
        DROPPED("dropped");

        private final String label;

        AlertOutcome(String label) {
            this.label = label;
        }

        public String label() {
            return label;
        }
    }
}
