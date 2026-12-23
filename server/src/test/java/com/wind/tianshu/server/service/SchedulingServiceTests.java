package com.wind.tianshu.server.service;

import com.wind.tianshu.protocol.CompleteRequest;
import com.wind.tianshu.protocol.ExecutionOutcome;
import com.wind.tianshu.protocol.HeartbeatRequest;
import com.wind.tianshu.protocol.HeartbeatResponse;
import com.wind.tianshu.protocol.PollRequest;
import com.wind.tianshu.protocol.ShardAssignment;
import com.wind.tianshu.protocol.ShardRef;
import com.wind.tianshu.server.domain.Attempt;
import com.wind.tianshu.server.domain.Job;
import com.wind.tianshu.server.domain.JobConfig;
import com.wind.tianshu.server.domain.JobKey;
import com.wind.tianshu.server.domain.Run;
import com.wind.tianshu.server.domain.Shard;
import com.wind.tianshu.server.domain.enums.AttemptOutcome;
import com.wind.tianshu.server.domain.enums.RunState;
import com.wind.tianshu.server.domain.enums.ShardState;
import com.wind.tianshu.server.domain.enums.TriggerType;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SchedulingServiceTests {

    private static final String APP = "order";

    private static final JobKey KEY = new JobKey(APP, "settle");

    private final TestScheduler scheduler = new TestScheduler();

    /**
     * 多个 Server 在同一时刻并发触发同一到期任务，只创建一个运行。
     */
    @Test
    void testConcurrentScheduleTriggerCreatesSingleRun() throws Exception {
        scheduler.jobs.create(KEY, JobConfig.builder("settle").cron("0 * * * * *").zoneId(ZoneOffset.UTC).build(), true);
        scheduler.clock.advance(Duration.ofSeconds(60));
        ScheduleTrigger[] servers = new ScheduleTrigger[8];
        for (int i = 0; i < servers.length; i++) {
            servers[i] = new ScheduleTrigger(scheduler.store, scheduler.clock, scheduler.settings);
        }

        int fired = 0;
        try (ExecutorService executor = Executors.newFixedThreadPool(servers.length)) {
            List<Future<Integer>> results = new ArrayList<>();
            for (ScheduleTrigger server : servers) {
                results.add(executor.submit(server::fireDue));
            }
            for (Future<Integer> result : results) {
                fired += result.get();
            }
        }

        List<Run> runs = scheduler.runs.listByJob(KEY, 10);
        assertEquals(1, fired);
        assertEquals(1, runs.size());
        assertEquals(TriggerType.SCHEDULED, runs.getFirst().trigger());
        assertEquals(TestScheduler.START.plusSeconds(60), runs.getFirst().scheduledTime());
    }

    /**
     * 默认不重叠：上一次运行未结束时，下一次计划触发被跳过，但计划时刻照常推进。
     */
    @Test
    void testOverlapSkipSkipsWhilePreviousRunning() {
        scheduler.jobs.create(KEY, JobConfig.builder("settle").cron("0 * * * * *").zoneId(ZoneOffset.UTC).build(), true);
        scheduler.clock.advance(Duration.ofSeconds(60));
        assertEquals(1, scheduler.trigger.fireDue());

        scheduler.clock.advance(Duration.ofSeconds(60));

        assertEquals(0, scheduler.trigger.fireDue());
        assertEquals(1, scheduler.runs.listByJob(KEY, 10).size());
        assertEquals(TestScheduler.START.plusSeconds(180), scheduler.jobs.find(KEY).nextFireTime());
    }

    /**
     * 两个活跃 Worker 领取 4 个分片时，每次最多拿到一半，避免一个 Worker 吞掉全部分片。
     */
    @Test
    void testPollSplitsShardsAcrossActiveWorkers() throws Exception {
        createManualJob(JobConfig.builder("settle").shardingTotal(4).shardingParameters(Map.of(2, "east")).build());
        heartbeat("w1");
        heartbeat("w2");
        scheduler.jobs.trigger(KEY, "q1", "2026-12-22");

        List<ShardAssignment> first = poll("w1", 10);
        List<ShardAssignment> second = poll("w2", 10);

        assertEquals(2, first.size());
        assertEquals(2, second.size());
        assertEquals(List.of(0, 1), first.stream().map(ShardAssignment::shardIndex).toList());
        ShardAssignment shard2 = second.getFirst();
        assertEquals(2, shard2.shardIndex());
        assertEquals("east", shard2.shardParameter());
        assertEquals("2026-12-22", shard2.jobParameter());
        assertEquals(4, shard2.shardTotal());
        assertEquals(1, shard2.attemptNo());
    }

    /**
     * 领取分片所需的 SQL 语句数与分片数无关。
     */
    @Test
    void testPollStatementCountIsConstant() throws Exception {
        createManualJob(JobConfig.builder("settle").shardingTotal(64).build());
        scheduler.jobs.trigger(KEY, "q1", null);
        scheduler.statements.set(0);

        List<ShardAssignment> claimed = poll("w1", 64);

        assertEquals(64, claimed.size());
        assertTrue(scheduler.statements.get() <= 6, "实际语句数：" + scheduler.statements.get());
    }

    /**
     * 全部分片成功后运行成功；之后同一执行的重复回报仍被视为过期。
     */
    @Test
    void testCompleteAllShardsSucceedsRun() throws Exception {
        createManualJob(JobConfig.builder("settle").shardingTotal(2).build());
        Run run = scheduler.jobs.trigger(KEY, "q1", null);
        List<ShardAssignment> claimed = poll("w1", 2);

        claimed.forEach(assignment -> assertTrue(complete("w1", assignment.ref(), ExecutionOutcome.SUCCEEDED, false)));

        assertEquals(RunState.SUCCEEDED, scheduler.runs.find(run.runId()).state());
        assertNotNull(scheduler.runs.find(run.runId()).finishedAt());
        assertFalse(complete("w1", claimed.getFirst().ref(), ExecutionOutcome.SUCCEEDED, false));
    }

    /**
     * 可重试的失败只重试失败分片，成功分片不重跑；预算用完后分片与运行失败，每次尝试都保留。
     */
    @Test
    void testFailedShardRetriesWithinBudgetThenFails() throws Exception {
        createManualJob(JobConfig.builder("settle").shardingTotal(2).maxAttempts(2).build());
        Run run = scheduler.jobs.trigger(KEY, "q1", null);
        List<ShardAssignment> first = poll("w1", 2);
        complete("w1", first.get(0).ref(), ExecutionOutcome.SUCCEEDED, false);
        complete("w1", first.get(1).ref(), ExecutionOutcome.FAILED, true);

        List<ShardAssignment> retry = poll("w1", 2);
        complete("w1", retry.getFirst().ref(), ExecutionOutcome.FAILED, true);

        assertEquals(1, retry.size());
        assertEquals(first.get(1).shardIndex(), retry.getFirst().shardIndex());
        assertEquals(2, retry.getFirst().attemptNo());
        assertEquals(RunState.FAILED, scheduler.runs.find(run.runId()).state());
        List<Attempt> attempts = scheduler.runs.attempts(run.runId(), retry.getFirst().shardIndex());
        assertEquals(List.of(AttemptOutcome.FAILED, AttemptOutcome.FAILED),
                attempts.stream().map(Attempt::outcome).toList());
    }

    /**
     * Worker 失联：租约到期后结果记为未知，开启 failover 时分片交给其他 Worker；旧执行的迟到回报被拒绝。
     */
    @Test
    void testLeaseExpiryFailsOverAndRejectsLateReport() throws Exception {
        createManualJob(JobConfig.builder("settle").maxAttempts(2).build());
        Run run = scheduler.jobs.trigger(KEY, "q1", null);
        ShardAssignment lost = poll("w1", 1).getFirst();

        scheduler.clock.advance(Duration.ofSeconds(31));
        assertEquals(1, scheduler.reaper.reap());
        ShardAssignment takeover = poll("w2", 1).getFirst();

        assertFalse(complete("w1", lost.ref(), ExecutionOutcome.SUCCEEDED, false));
        assertTrue(complete("w2", takeover.ref(), ExecutionOutcome.SUCCEEDED, false));
        assertEquals(RunState.SUCCEEDED, scheduler.runs.find(run.runId()).state());
        assertEquals(List.of(AttemptOutcome.LOST, AttemptOutcome.SUCCEEDED),
                scheduler.runs.attempts(run.runId(), 0).stream().map(Attempt::outcome).toList());
    }

    /**
     * Worker 没收到领取响应：宽限期后心跳没有上报该分片，Server 收回且不消耗重试预算。
     */
    @Test
    void testUndeliveredClaimIsRecoveredWithoutConsumingBudget() throws Exception {
        createManualJob(JobConfig.builder("settle").build());
        Run run = scheduler.jobs.trigger(KEY, "q1", null);
        poll("w1", 1);

        scheduler.clock.advance(Duration.ofSeconds(5));
        heartbeat("w1");
        assertEquals(ShardState.RUNNING, shard(run, 0).state());

        scheduler.clock.advance(Duration.ofSeconds(6));
        heartbeat("w1");
        Shard recovered = shard(run, 0);

        assertEquals(ShardState.PENDING, recovered.state());
        assertEquals(0, recovered.failureCount());
        assertEquals(2, poll("w1", 1).getFirst().attemptNo());
    }

    /**
     * 心跳为持有的执行续租；租约因此不会到期。
     */
    @Test
    void testHeartbeatRenewsLease() throws Exception {
        createManualJob(JobConfig.builder("settle").build());
        Run run = scheduler.jobs.trigger(KEY, "q1", null);
        ShardAssignment assignment = poll("w1", 1).getFirst();

        for (int i = 0; i < 6; i++) {
            scheduler.clock.advance(Duration.ofSeconds(10));
            assertEquals(List.of(), heartbeat("w1", assignment.ref()).cancel());
        }
        scheduler.reaper.reap();

        assertEquals(ShardState.RUNNING, shard(run, 0).state());
    }

    /**
     * 取消运行：待领取分片立即取消，运行中的分片在心跳中收到取消，回报取消后运行结束。
     */
    @Test
    void testCancelRunStopsPendingAndRunningShards() throws Exception {
        createManualJob(JobConfig.builder("settle").shardingTotal(2).build());
        Run run = scheduler.jobs.trigger(KEY, "q1", null);
        ShardAssignment running = poll("w1", 1).getFirst();

        Run cancelling = scheduler.runs.cancel(run.runId());
        HeartbeatResponse response = heartbeat("w1", running.ref());
        complete("w1", running.ref(), ExecutionOutcome.CANCELLED, false);

        assertTrue(cancelling.cancelRequested());
        assertEquals(RunState.RUNNING, cancelling.state());
        assertEquals(List.of(running.ref()), response.cancel());
        assertEquals(RunState.CANCELLED, scheduler.runs.find(run.runId()).state());
        assertTrue(poll("w2", 2).isEmpty());
    }

    /**
     * 超时的执行在心跳中收到取消且不再续租；不响应取消时租约到期按结果未知处理。
     */
    @Test
    void testTimeoutCancelsAndStopsRenewal() throws Exception {
        createManualJob(JobConfig.builder("settle").timeout(Duration.ofSeconds(15)).failover(false).build());
        Run run = scheduler.jobs.trigger(KEY, "q1", null);
        ShardAssignment assignment = poll("w1", 1).getFirst();
        assertEquals(TestScheduler.START.plusSeconds(15), assignment.deadline());

        scheduler.clock.advance(Duration.ofSeconds(20));
        assertEquals(List.of(assignment.ref()), heartbeat("w1", assignment.ref()).cancel());
        scheduler.clock.advance(Duration.ofSeconds(11));
        scheduler.reaper.reap();

        assertEquals(ShardState.FAILED, shard(run, 0).state());
        assertEquals(RunState.FAILED, scheduler.runs.find(run.runId()).state());
    }

    /**
     * 手动触发按请求号幂等；重跑失败分片生成新运行，原运行历史不变。
     */
    @Test
    void testManualTriggerIsIdempotentAndRerunCreatesNewRun() throws Exception {
        createManualJob(JobConfig.builder("settle").shardingTotal(3).build());
        Run run = scheduler.jobs.trigger(KEY, "q1", null);
        assertEquals(run.runId(), scheduler.jobs.trigger(KEY, "q1", null).runId());
        for (ShardAssignment assignment : poll("w1", 3)) {
            ExecutionOutcome outcome = assignment.shardIndex() == 1 ? ExecutionOutcome.FAILED : ExecutionOutcome.SUCCEEDED;
            complete("w1", assignment.ref(), outcome, false);
        }

        Run rerun = scheduler.runs.rerun(run.runId(), RunService.RerunScope.FAILED, "r1");

        assertEquals(RunState.FAILED, scheduler.runs.find(run.runId()).state());
        assertEquals(TriggerType.RERUN, rerun.trigger());
        assertEquals(run.runId(), rerun.rerunOf());
        assertEquals(List.of(1), scheduler.runs.shards(rerun.runId()).stream().map(Shard::shardIndex).toList());
        assertEquals(rerun.runId(), scheduler.runs.rerun(run.runId(), RunService.RerunScope.FAILED, "r1").runId());
    }

    /**
     * 版本不一致的修改被拒绝；修改不影响已创建运行的配置快照。
     */
    @Test
    void testUpdateRequiresVersionAndKeepsRunSnapshot() {
        Job job = createManualJob(JobConfig.builder("settle").jobParameter("v1").build());
        Run run = scheduler.jobs.trigger(KEY, "q1", null);

        Job updated = scheduler.jobs.update(KEY, JobConfig.builder("settle").jobParameter("v2").build(), job.version());

        assertEquals(job.version() + 1, updated.version());
        assertThrows(JobOperationException.class,
                () -> scheduler.jobs.update(KEY, JobConfig.builder("settle").build(), job.version()));
        assertEquals("v1", scheduler.runs.find(run.runId()).config().jobParameter());
    }

    private Job createManualJob(JobConfig config) {
        return scheduler.jobs.create(KEY, config, true);
    }

    private List<ShardAssignment> poll(String workerId, int maxShards) throws InterruptedException {
        return scheduler.workers.poll(new PollRequest(APP, workerId, Set.of("settle"), maxShards, 0));
    }

    private HeartbeatResponse heartbeat(String workerId, ShardRef... running) {
        return scheduler.workers.heartbeat(new HeartbeatRequest(APP, workerId, Set.of("settle"), 4, List.of(running)));
    }

    private boolean complete(String workerId, ShardRef ref, ExecutionOutcome outcome, boolean retryable) {
        return scheduler.workers.complete(new CompleteRequest(workerId, ref, outcome, retryable, null));
    }

    private Shard shard(Run run, int index) {
        return scheduler.runs.shards(run.runId()).get(index);
    }
}
