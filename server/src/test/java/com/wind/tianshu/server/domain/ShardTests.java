package com.wind.tianshu.server.domain;

import com.wind.tianshu.server.domain.enums.AttemptOutcome;
import com.wind.tianshu.server.domain.enums.ShardState;
import com.wind.tianshu.server.domain.enums.TriggerType;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ShardTests {

    private static final Instant NOW = Instant.parse("2026-12-23T10:00:00Z");

    private static final Duration LEASE = Duration.ofSeconds(30);

    /**
     * 新运行按配置快照生成全部分片，分片参数取自配置，未配置的为空串。
     */
    @Test
    void testNewShardsUseConfigSnapshot() {
        JobConfig config = JobConfig.builder("settle").shardingTotal(3).shardingParameters(Map.of(1, "east")).build();

        List<Shard> shards = run(config).newShards(NOW);

        assertEquals(List.of(0, 1, 2), shards.stream().map(Shard::shardIndex).toList());
        assertEquals(List.of("", "east", ""), shards.stream().map(Shard::parameter).toList());
        assertTrue(shards.stream().allMatch(shard -> shard.isClaimable(NOW)));
    }

    /**
     * 领取后执行序号加 1、持有租约，只有同一 Worker 的同一执行被视为持有者。
     */
    @Test
    void testClaimGrantsLeaseAndFencingToken() {
        Shard claimed = pending(JobConfig.builder("settle").build()).claim("w1", NOW, LEASE, Duration.ZERO);

        assertEquals(ShardState.RUNNING, claimed.state());
        assertEquals(1, claimed.attemptNo());
        assertEquals(NOW.plus(LEASE), claimed.leaseUntil());
        assertTrue(claimed.isHeldBy("w1", 1));
        assertFalse(claimed.isHeldBy("w2", 1));
        assertFalse(claimed.isHeldBy("w1", 0));
        assertThrows(IllegalStateException.class, () -> claimed.claim("w2", NOW, LEASE, Duration.ZERO));
    }

    /**
     * 可重试的失败在预算内回到待领取，退避期间不可领取，失败次数加 1。
     */
    @Test
    void testSettleRetryableFailureWithinBudgetRetries() {
        JobConfig config = JobConfig.builder("settle").maxAttempts(3).retryBackoff(Duration.ofSeconds(10)).build();
        Shard claimed = pending(config).claim("w1", NOW, LEASE, Duration.ZERO);

        Shard settled = claimed.settle(AttemptOutcome.FAILED, true, false, config, NOW);

        assertEquals(ShardState.PENDING, settled.state());
        assertEquals(1, settled.failureCount());
        assertNull(settled.workerId());
        assertFalse(settled.isClaimable(NOW.plusSeconds(9)));
        assertTrue(settled.isClaimable(NOW.plusSeconds(10)));
    }

    /**
     * 预算耗尽或业务声明不可重试时记为失败。
     */
    @Test
    void testSettleFailureWithExhaustedBudgetOrNonRetryableFails() {
        JobConfig config = JobConfig.builder("settle").maxAttempts(2).build();
        Shard secondAttempt = pending(config).claim("w1", NOW, LEASE, Duration.ZERO)
                .settle(AttemptOutcome.FAILED, true, false, config, NOW)
                .claim("w1", NOW, LEASE, Duration.ZERO);

        Shard exhausted = secondAttempt.settle(AttemptOutcome.FAILED, true, false, config, NOW);
        Shard nonRetryable = pending(config).claim("w1", NOW, LEASE, Duration.ZERO)
                .settle(AttemptOutcome.FAILED, false, false, config, NOW);

        assertEquals(ShardState.FAILED, exhausted.state());
        assertEquals(2, exhausted.failureCount());
        assertEquals(ShardState.FAILED, nonRetryable.state());
    }

    /**
     * 结果未知是否重试只看 failover。
     */
    @Test
    void testSettleLostFollowsFailover() {
        JobConfig withFailover = JobConfig.builder("settle").maxAttempts(2).failover(true).build();
        JobConfig withoutFailover = JobConfig.builder("settle").maxAttempts(2).failover(false).build();

        Shard retried = pending(withFailover).claim("w1", NOW, LEASE, Duration.ZERO)
                .settle(AttemptOutcome.LOST, false, false, withFailover, NOW);
        Shard failed = pending(withoutFailover).claim("w1", NOW, LEASE, Duration.ZERO)
                .settle(AttemptOutcome.LOST, false, false, withoutFailover, NOW);

        assertEquals(ShardState.PENDING, retried.state());
        assertEquals(ShardState.FAILED, failed.state());
    }

    /**
     * 运行已请求取消时，失败或结果未知都记为取消，不再重试。
     */
    @Test
    void testSettleWithCancelRequestedCancels() {
        JobConfig config = JobConfig.builder("settle").maxAttempts(3).build();
        Shard claimed = pending(config).claim("w1", NOW, LEASE, Duration.ZERO);

        assertEquals(ShardState.CANCELLED,
                claimed.settle(AttemptOutcome.FAILED, true, true, config, NOW).state());
        assertEquals(ShardState.CANCELLED,
                claimed.settle(AttemptOutcome.LOST, false, true, config, NOW).state());
    }

    /**
     * 收回未送达的领取：立即可再领取，执行序号保留以拒绝旧执行，不消耗失败次数。
     */
    @Test
    void testUnclaimKeepsFencingTokenAndBudget() {
        JobConfig config = JobConfig.builder("settle").build();
        Shard unclaimed = pending(config).claim("w1", NOW, LEASE, Duration.ZERO).unclaim(NOW);

        Shard reclaimed = unclaimed.claim("w2", NOW, LEASE, Duration.ZERO);

        assertEquals(0, unclaimed.failureCount());
        assertEquals(2, reclaimed.attemptNo());
        assertFalse(reclaimed.isHeldBy("w1", 1));
    }

    /**
     * 租约到期按租约时刻判断；超时时刻在领取时按配置确定，未配置超时则永不超时。
     */
    @Test
    void testLeaseExpiryAndDeadline() {
        Shard unlimited = pending(JobConfig.builder("settle").build()).claim("w1", NOW, LEASE, Duration.ZERO);
        Shard limited = pending(JobConfig.builder("settle").build()).claim("w1", NOW, LEASE, Duration.ofSeconds(60));

        assertFalse(unlimited.isLeaseExpired(NOW.plus(LEASE)));
        assertTrue(unlimited.isLeaseExpired(NOW.plus(LEASE).plusMillis(1)));
        assertFalse(unlimited.isPastDeadline(NOW.plusSeconds(3600)));
        assertFalse(limited.isPastDeadline(NOW.plusSeconds(60)));
        assertTrue(limited.isPastDeadline(NOW.plusSeconds(61)));
    }

    private static Shard pending(JobConfig config) {
        return run(config).newShards(List.of(0), NOW).getFirst();
    }

    private static Run run(JobConfig config) {
        return Run.start("r1", new JobKey("order", "settle"), config, TriggerType.MANUAL, Run.manualTriggerKey("q1"),
                NOW, null, NOW);
    }
}
