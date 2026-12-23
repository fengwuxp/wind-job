package com.wind.tianshu.server.domain;

import com.wind.tianshu.server.domain.enums.MisfirePolicy;
import com.wind.tianshu.server.domain.enums.OverlapPolicy;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.springframework.scheduling.support.CronExpression;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * 任务配置。运行创建时会冻结一份快照，之后修改任务不影响已创建的运行。
 *
 * @param handler            Worker 侧处理器名称
 * @param cron               Spring 6 段 Cron 表达式；为空表示只能手动触发
 * @param zoneId             计划所用时区
 * @param shardingTotal      分片总数
 * @param shardingParameters 分片序号到分片参数的映射，未配置的分片参数为空串
 * @param jobParameter       任务参数
 * @param failover           执行中失联（LOST）是否自动重试
 * @param maxAttempts        每个分片最多执行次数（含首次）
 * @param retryBackoff       重试前等待时长
 * @param timeout            单次执行超时，{@link Duration#ZERO} 表示不限
 * @param misfire            错过触发的处理策略
 * @param overlap            上次运行未结束时的计划触发策略
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public record JobConfig(String handler, @Nullable String cron, ZoneId zoneId, int shardingTotal,
                        Map<Integer, String> shardingParameters, String jobParameter, boolean failover, int maxAttempts,
                        Duration retryBackoff, Duration timeout, MisfirePolicy misfire, OverlapPolicy overlap) {

    static final int MAX_SHARDING_TOTAL = 10_000;

    static final int MAX_ATTEMPTS = 100;

    static final int MAX_JOB_PARAMETER_LENGTH = 8_192;

    static final int MAX_SHARD_PARAMETER_LENGTH = 1_024;

    public JobConfig {
        JobKey.requireIdentifier(handler, "handler");
        if (cron != null && !CronExpression.isValidExpression(cron)) {
            throw new IllegalArgumentException("cron 表达式不合法：" + cron);
        }
        Objects.requireNonNull(zoneId, "zoneId");
        if (shardingTotal < 1 || shardingTotal > MAX_SHARDING_TOTAL) {
            throw new IllegalArgumentException("shardingTotal 必须在 1-" + MAX_SHARDING_TOTAL + " 之间");
        }
        shardingParameters = copyShardingParameters(shardingParameters, shardingTotal);
        Objects.requireNonNull(jobParameter, "jobParameter");
        if (jobParameter.length() > MAX_JOB_PARAMETER_LENGTH) {
            throw new IllegalArgumentException("jobParameter 长度不能超过 " + MAX_JOB_PARAMETER_LENGTH);
        }
        if (maxAttempts < 1 || maxAttempts > MAX_ATTEMPTS) {
            throw new IllegalArgumentException("maxAttempts 必须在 1-" + MAX_ATTEMPTS + " 之间");
        }
        requireNotNegative(retryBackoff, "retryBackoff");
        requireNotNegative(timeout, "timeout");
        Objects.requireNonNull(misfire, "misfire");
        Objects.requireNonNull(overlap, "overlap");
    }

    /**
     * 以默认值创建配置构建器：手动触发、1 个分片、失联自动重试、执行 1 次、不限超时、错过补跑一次、不重叠。
     *
     * @param handler 处理器名称
     * @return 构建器
     */
    public static Builder builder(String handler) {
        return new Builder(handler);
    }

    /**
     * @return 以当前配置为初值的构建器
     */
    public Builder toBuilder() {
        return new Builder(handler)
                .cron(cron)
                .zoneId(zoneId)
                .shardingTotal(shardingTotal)
                .shardingParameters(shardingParameters)
                .jobParameter(jobParameter)
                .failover(failover)
                .maxAttempts(maxAttempts)
                .retryBackoff(retryBackoff)
                .timeout(timeout)
                .misfire(misfire)
                .overlap(overlap);
    }

    /**
     * @param shardIndex 分片序号
     * @return 该分片的参数，未配置时为空串
     */
    public String shardParameter(int shardIndex) {
        return shardingParameters.getOrDefault(shardIndex, "");
    }

    /**
     * 计算严格晚于给定时刻的下一个计划时刻。
     *
     * @param after 基准时刻
     * @return 下一个计划时刻；没有配置 Cron 或表达式不再命中时为空
     */
    public @Nullable Instant nextFireTime(Instant after) {
        if (cron == null) {
            return null;
        }
        ZonedDateTime next = CronExpression.parse(cron).next(after.atZone(zoneId));
        return next == null ? null : next.toInstant();
    }

    /**
     * @return 是否配置了执行超时
     */
    public boolean hasTimeout() {
        return !timeout.isZero();
    }

    private static Map<Integer, String> copyShardingParameters(Map<Integer, String> parameters, int shardingTotal) {
        TreeMap<Integer, String> copy = new TreeMap<>(parameters);
        copy.forEach((index, value) -> {
            if (index < 0 || index >= shardingTotal) {
                throw new IllegalArgumentException("分片参数的序号超出范围：" + index);
            }
            if (value.length() > MAX_SHARD_PARAMETER_LENGTH) {
                throw new IllegalArgumentException("分片参数长度不能超过 " + MAX_SHARD_PARAMETER_LENGTH + "：" + index);
            }
        });
        return Map.copyOf(copy);
    }

    private static void requireNotNegative(Duration value, String field) {
        Objects.requireNonNull(value, field);
        if (value.isNegative()) {
            throw new IllegalArgumentException(field + " 不能为负数");
        }
    }

    /**
     * {@link JobConfig} 构建器。
     */
    public static final class Builder {

        private final String handler;

        private @Nullable String cron;

        private ZoneId zoneId = ZoneId.systemDefault();

        private int shardingTotal = 1;

        private Map<Integer, String> shardingParameters = Map.of();

        private String jobParameter = "";

        private boolean failover = true;

        private int maxAttempts = 1;

        private Duration retryBackoff = Duration.ZERO;

        private Duration timeout = Duration.ZERO;

        private MisfirePolicy misfire = MisfirePolicy.FIRE_ONCE;

        private OverlapPolicy overlap = OverlapPolicy.SKIP;

        private Builder(String handler) {
            this.handler = handler;
        }

        public Builder cron(@Nullable String cron) {
            this.cron = cron;
            return this;
        }

        public Builder zoneId(ZoneId zoneId) {
            this.zoneId = zoneId;
            return this;
        }

        public Builder shardingTotal(int shardingTotal) {
            this.shardingTotal = shardingTotal;
            return this;
        }

        public Builder shardingParameters(Map<Integer, String> shardingParameters) {
            this.shardingParameters = shardingParameters;
            return this;
        }

        public Builder jobParameter(String jobParameter) {
            this.jobParameter = jobParameter;
            return this;
        }

        public Builder failover(boolean failover) {
            this.failover = failover;
            return this;
        }

        public Builder maxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
            return this;
        }

        public Builder retryBackoff(Duration retryBackoff) {
            this.retryBackoff = retryBackoff;
            return this;
        }

        public Builder timeout(Duration timeout) {
            this.timeout = timeout;
            return this;
        }

        public Builder misfire(MisfirePolicy misfire) {
            this.misfire = misfire;
            return this;
        }

        public Builder overlap(OverlapPolicy overlap) {
            this.overlap = overlap;
            return this;
        }

        public JobConfig build() {
            return new JobConfig(handler, cron, zoneId, shardingTotal, shardingParameters, jobParameter, failover,
                    maxAttempts, retryBackoff, timeout, misfire, overlap);
        }
    }
}
