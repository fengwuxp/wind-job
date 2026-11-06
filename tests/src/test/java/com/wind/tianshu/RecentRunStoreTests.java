package com.wind.tianshu;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.query.JobRunQuery;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.support.LegacyEmbeddedDatabase;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 新受理与升级旧历史共同消费正式时间索引查询；精度、范围及游标不依赖随机ID的时间含义。
 *
 * @author wuxp
 * @since 2026-11-06
 */
class RecentRunStoreTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final JobKey KEY = new JobKey("billing", "daily");
    private static final Instant TIME = Instant.parse("2026-11-06T01:02:03.123456789Z");

    @TempDir
    Path directory;

    /** 真正受理的新运行立即出现在时间查询中，旧runId查询保持原语义。 */
    @Test
    void testNewAdmissionIsIndexedAndReopenKeepsCurrentState() {
        Path database = directory.resolve("scheduler");
        JobRun accepted;
        try (var store = EmbeddedSchedulerStore.create(database, MAPPER, new SpringCronScheduleCalculator())) {
            store.declareHandler(KEY.application(), "scan", new HandlerCapability("v1", RecoveryMode.NONE));
            store.createJob(KEY, "scan", "input", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), null),
                    JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
            accepted = store.acceptShardRun(KEY, 1, "first", Instant.EPOCH, null);
            assertEquals(List.of(accepted), store.queryRecentRuns(query(JobRunState.OPEN, null, null, null, 10)));
            assertEquals(List.of(accepted), store.queryRuns(KEY, null, 10));
            store.requestCancellation(accepted.runId());
            var work = store.queryWorkItems(accepted.runId(), null, 10).getFirst();
            store.stopWorkItem(work.workItemId());
            var cancelled = store.findRun(accepted.runId());
            assertTrue(store.closeRun(cancelled.runId(), cancelled.version()));
            assertTrue(store.queryRecentRuns(query(JobRunState.OPEN, null, null, null, 10)).isEmpty());
        }
        try (var store = open(database)) {
            var page = store.queryRecentRuns(query(JobRunState.CANCELLED, accepted.acceptedAt(), accepted.acceptedAt().plusNanos(1), null, 10));
            assertEquals(1, page.size());
            assertEquals(accepted.runId(), page.getFirst().runId());
            assertEquals(accepted.acceptedAt(), page.getFirst().acceptedAt());
        }
    }

    /** 同一纳秒按ID倒序，相差一纳秒及负epoch保留；过滤在限量之前执行且不串应用或任务。 */
    @Test
    void testMigratedHistoryUsesExactTimeAndStableExclusiveCursor() throws Exception {
        Path source = directory.resolve("source");
        Path target = directory.resolve("target");
        try (var old = new LegacyEmbeddedDatabase(source)) {
            old.addRun(KEY, "z-old", Instant.ofEpochSecond(-1, 999999999), JobRunState.FAILED);
            old.addRun(KEY, "middle-a", TIME, JobRunState.FAILED);
            old.addRun(KEY, "middle-b", TIME, JobRunState.UNKNOWN);
            old.addRun(KEY, "a-new", TIME.plusNanos(1), JobRunState.FAILED);
            old.addRun(new JobKey("other", "daily"), "other-app", TIME.plusSeconds(1), JobRunState.FAILED);
            old.addRun(new JobKey("billing", "another"), "other-job", TIME.plusSeconds(1), JobRunState.FAILED);
        }
        EmbeddedSchedulerStore.upgradeCopy(source, target, MAPPER);
        try (var store = open(target)) {
            List<JobRun> collected = new ArrayList<>();
            JobRun last = null;
            do {
                var page = store.queryRecentRuns(query(null, null, null, last, 2));
                if (page.isEmpty()) {
                    break;
                }
                collected.addAll(page);
                last = page.getLast();
                assertTrue(collected.size() <= 4);
            } while (true);
            assertEquals(List.of("a-new", "middle-b", "middle-a", "z-old"), ids(collected));
            assertEquals(List.of("a-new", "middle-a", "z-old"), ids(store.queryRecentRuns(query(JobRunState.FAILED, null, null, null, 10))));
            assertEquals(List.of("middle-b"), ids(store.queryRecentRuns(query(JobRunState.UNKNOWN, null, null, null, 1))));
            assertEquals(List.of("middle-b", "middle-a"), ids(store.queryRecentRuns(query(null, TIME, TIME.plusNanos(1), null, 10))));
            assertEquals(List.of("z-old"), ids(store.queryRecentRuns(query(null, Instant.ofEpochSecond(-1, 999999999), Instant.EPOCH, null, 10))));
            assertEquals(List.of("a-new", "middle-a", "middle-b", "z-old"), ids(store.queryRuns(KEY, null, 10)));
            assertEquals(List.of("middle-b", "z-old"), ids(store.queryRuns(KEY, "middle-a", 10)));
        }
    }

    /** 首页后新受理的运行不挤入旧游标之后，重新查首屏才能看到新增事实。 */
    @Test
    void testNewRunBetweenPagesDoesNotDuplicatePreviousPage() throws Exception {
        Path source = directory.resolve("source");
        Path target = directory.resolve("target");
        try (var old = new LegacyEmbeddedDatabase(source)) {
            old.addRun(KEY, "old-a", Instant.EPOCH, JobRunState.SUCCEEDED);
            old.addRun(KEY, "old-b", Instant.EPOCH, JobRunState.FAILED);
        }
        EmbeddedSchedulerStore.upgradeCopy(source, target, MAPPER);
        try (var store = open(target)) {
            JobRun first = store.queryRecentRuns(query(null, null, null, null, 1)).getFirst();
            JobRun added = store.acceptShardRun(KEY, 1, "new-trigger", Instant.EPOCH, null);
            assertEquals(List.of("old-a"), ids(store.queryRecentRuns(query(null, null, null, first, 10))));
            assertEquals(added, store.queryRecentRuns(query(null, null, null, null, 1)).getFirst());
        }
    }

    private static JobRunQuery query(JobRunState state, Instant from, Instant until, JobRun before, int limit) {
        if (before == null) {
            return new JobRunQuery(KEY, state, from, until, null, null, limit);
        }
        return new JobRunQuery(KEY, state, from, until, before.acceptedAt(), before.runId(), limit);
    }

    private static List<String> ids(List<JobRun> runs) {
        return runs.stream().map(JobRun::runId).toList();
    }

    private static EmbeddedSchedulerStore open(Path directory) {
        return EmbeddedSchedulerStore.open(directory, MAPPER, new SpringCronScheduleCalculator());
    }
}
