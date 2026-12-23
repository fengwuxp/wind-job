package com.wind.tianshu.server.http;

import com.wind.tianshu.server.domain.JobConfig;
import com.wind.tianshu.server.domain.enums.MisfirePolicy;
import com.wind.tianshu.server.domain.enums.OverlapPolicy;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.DateTimeException;
import java.time.Duration;
import java.time.ZoneId;
import java.util.Map;

/**
 * 创建或修改任务的请求体。修改是整体替换：未提供的字段取默认值。
 *
 * @param name               任务名称，创建时必填；修改时以路径为准
 * @param handler            处理器名称，必填
 * @param cron               Cron 表达式；为空表示只能手动触发
 * @param zoneId             时区，默认 Server 时区
 * @param shardingTotal      分片总数，默认 1
 * @param shardingParameters 分片参数
 * @param jobParameter       任务参数
 * @param failover           失联是否自动重试，默认 true
 * @param maxAttempts        每个分片最多执行次数，默认 1
 * @param retryBackoff       重试退避，ISO-8601 时长，默认 0
 * @param timeout            执行超时，ISO-8601 时长，默认不限
 * @param misfire            错过触发策略，默认 FIRE_ONCE
 * @param overlap            重叠策略，默认 SKIP
 * @param enabled            创建时是否启用，默认 true；修改时忽略
 * @param version            修改时必填，为读到的版本
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
record JobRequest(@Nullable String name, @Nullable String handler, @Nullable String cron, @Nullable String zoneId,
                  @Nullable Integer shardingTotal, @Nullable Map<Integer, String> shardingParameters,
                  @Nullable String jobParameter, @Nullable Boolean failover, @Nullable Integer maxAttempts,
                  @Nullable Duration retryBackoff, @Nullable Duration timeout, @Nullable MisfirePolicy misfire,
                  @Nullable OverlapPolicy overlap, @Nullable Boolean enabled, @Nullable Long version) {

    JobConfig toConfig() {
        if (handler == null) {
            throw new IllegalArgumentException("handler 不能为空");
        }
        JobConfig.Builder builder = JobConfig.builder(handler).cron(cron == null || cron.isBlank() ? null : cron);
        if (zoneId != null) {
            try {
                builder.zoneId(ZoneId.of(zoneId));
            } catch (DateTimeException e) {
                throw new IllegalArgumentException("zoneId 不合法：" + zoneId, e);
            }
        }
        if (shardingTotal != null) {
            builder.shardingTotal(shardingTotal);
        }
        if (shardingParameters != null) {
            builder.shardingParameters(shardingParameters);
        }
        if (jobParameter != null) {
            builder.jobParameter(jobParameter);
        }
        if (failover != null) {
            builder.failover(failover);
        }
        if (maxAttempts != null) {
            builder.maxAttempts(maxAttempts);
        }
        if (retryBackoff != null) {
            builder.retryBackoff(retryBackoff);
        }
        if (timeout != null) {
            builder.timeout(timeout);
        }
        if (misfire != null) {
            builder.misfire(misfire);
        }
        if (overlap != null) {
            builder.overlap(overlap);
        }
        return builder.build();
    }

    String requireName() {
        if (name == null) {
            throw new IllegalArgumentException("name 不能为空");
        }
        return name;
    }

    long requireVersion() {
        if (version == null) {
            throw new IllegalArgumentException("version 不能为空");
        }
        return version;
    }
}
