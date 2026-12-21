package com.wind.tianshu;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.server.logging.AttemptLogArchive;
import com.wind.tianshu.server.logging.AttemptLogArchive.Outcome;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.support.AdjustableClock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.databind.json.JsonMapper;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 日志归档的真实文件、原执行归属与有界保留行为；调度事实由正式内嵌 Store 产生。
 *
 * @author wuxp
 * @since 2026-11-07
 */
class AttemptLogArchiveTests {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private static final JobKey KEY = new JobKey("billing", "logs");

    private static final String OWNER = "7:billing:ab767fbc-a0fb-4cb8-a5aa-aaad57d60660";

    private static final Duration RETENTION = Duration.ofHours(1);

    @TempDir
    Path directory;

    /** 已接受正文重开后仍可查询；重复请求不重复计数，分页及已知缺口保持原事实。 */
    @Test
    void testAcceptedEventsSurviveReopenAndExactReplay() {
        try (EmbeddedSchedulerStore store = createStore()) {
            String attempt = createAttempt(store);
            AdjustableClock clock = clock(store, attempt);
            ObjectNode body = batch(3, true);
            body.withArray("events").add(event(1, "first <script>", false)).add(event(3, "third", true));
            try (AttemptLogArchive archive = archive(store, clock, 32768)) {
                assertEquals("UNKNOWN", archive.query("billing", attempt, 0, 10).path("state").stringValue());
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 1, body));
            }
            try (AttemptLogArchive archive = archive(store, clock, 32768)) {
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 1, body));
                var first = archive.query("billing", attempt, 0, 1);
                assertEquals("ENDED", first.path("state").stringValue());
                assertEquals(2, first.path("receivedCount").longValue());
                assertEquals(1, first.path("droppedCount").longValue());
                assertEquals(1, first.path("truncatedCount").longValue());
                assertEquals("first <script>", first.path("events").get(0).path("message").stringValue());
                assertTrue(first.path("hasMore").booleanValue());
                assertEquals(1, first.path("nextAfterSequence").longValue());
                var second = archive.query("billing", attempt, 1, 1);
                assertEquals(3, second.path("events").get(0).path("sequence").longValue());
                assertFalse(second.path("hasMore").booleanValue());
                ObjectNode changed = body.deepCopy();
                changed.put("finished", false);
                assertError(SchedulerError.REQUEST_CONFLICT, () -> archive.append("billing", OWNER, attempt, 1, changed));
            }
        }
    }

    /** 空 BEGIN 只证明采集开始；没有 END 时不能因为没有正文而宣布完整。 */
    @Test
    void testEmptyBeginRemainsReceivingUntilEnd() {
        try (EmbeddedSchedulerStore store = createStore()) {
            String attempt = createAttempt(store);
            try (AttemptLogArchive archive = archive(store, clock(store, attempt), 32768)) {
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 1, batch(0, false)));
                assertEquals("RECEIVING", archive.query("billing", attempt, 0, 10).path("state").stringValue());
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 2, batch(0, true)));
                assertEquals("ENDED", archive.query("billing", attempt, 0, 10).path("state").stringValue());
                assertError(SchedulerError.STATE_CONFLICT, () -> archive.append("billing", OWNER, attempt, 3, batch(0, true)));
            }
        }
    }

    /** 迟到日志可归入已结束的原尝试；应用或 Worker 不匹配仍被拒绝。 */
    @Test
    void testLateLogsUseOriginalAttemptOwnership() {
        try (EmbeddedSchedulerStore store = createStore()) {
            String attempt = createAttempt(store);
            store.releaseNotStarted(attempt, OWNER, "release", "business did not start");
            try (AttemptLogArchive archive = archive(store, clock(store, attempt), 32768)) {
                assertError(SchedulerError.ACCESS_DENIED, () -> archive.append("other", OWNER, attempt, 1, batch(0, false)));
                assertError(SchedulerError.ACCESS_DENIED, () -> archive.append("billing", "another-worker", attempt, 1, batch(0, false)));
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 1, batch(0, true)));
                assertError(SchedulerError.ACCESS_DENIED, () -> archive.query("other", attempt, 0, 10));
                assertError(SchedulerError.NOT_FOUND, () -> archive.query("billing", "missing", 0, 10));
            }
        }
    }

    /** 存储不可用时，首次查询不能伪造空日志。重开的归档仍可用原归属读取和重放。 */
    @Test
    void testPersistedOwnershipSurvivesStoreShutdown() {
        EmbeddedSchedulerStore store = createStore();
        String attempt;
        AdjustableClock clock;
        try (store) {
            attempt = createAttempt(store);
            clock = clock(store, attempt);
            try (AttemptLogArchive archive = archive(store, clock, 32768)) {
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 1, batch(0, true)));
            }
        }
        try (AttemptLogArchive archive = archive(store, clock, 32768)) {
            assertError(SchedulerError.UNAVAILABLE, () -> archive.query("billing", "unseen", 0, 10));
            assertEquals("ENDED", archive.query("billing", attempt, 0, 10).path("state").stringValue());
            assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 1, batch(0, true)));
            assertError(SchedulerError.ACCESS_DENIED, () -> archive.query("other", attempt, 0, 10));
            assertError(SchedulerError.ACCESS_DENIED, () -> archive.append("billing", "other", attempt, 1, batch(0, true)));
        }
    }

    /** 正文预算耗尽仍留有记录 LIMIT 与最终 END 的空间；被拒正文不能计作已接受。 */
    @Test
    void testLimitPreservesEndAndKnownGap() {
        try (EmbeddedSchedulerStore store = createStore()) {
            String attempt = createAttempt(store);
            AdjustableClock clock = clock(store, attempt);
            try (AttemptLogArchive archive = archive(store, clock, 4096)) {
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 1, batch(0, false)));
                ObjectNode oversized = batch(1, false);
                oversized.withArray("events").add(event(1, "x".repeat(5000), false));
                assertEquals(Outcome.LIMITED, archive.append("billing", OWNER, attempt, 2, oversized));
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 2, batch(1, true)));
            }
            try (AttemptLogArchive archive = archive(store, clock, 4096)) {
                var result = archive.query("billing", attempt, 0, 10);
                assertEquals("ENDED", result.path("state").stringValue());
                assertTrue(result.path("limited").booleanValue());
                assertEquals(0, result.path("receivedCount").longValue());
                assertEquals(1, result.path("droppedCount").longValue());
                assertTrue(result.path("events").isEmpty());
            }
        }
    }

    /** 过期清理持久保存准入水位，时钟回拨和原批重放都不能重新建立正文。 */
    @Test
    void testExpirationCannotBeReversedByClockOrReplay() {
        try (EmbeddedSchedulerStore store = createStore()) {
            String attempt = createAttempt(store);
            AdjustableClock clock = clock(store, attempt);
            Instant started = clock.instant();
            try (AttemptLogArchive archive = archive(store, clock, 32768)) {
                ObjectNode body = batch(1, false);
                body.withArray("events").add(event(1, "kept until expiry", false));
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 1, body));
                clock.advance(RETENTION);
                assertEquals("EXPIRED", archive.query("billing", attempt, 0, 10).path("state").stringValue());
            }
            clock.set(started);
            try (AttemptLogArchive archive = archive(store, clock, 32768)) {
                assertEquals(Outcome.EXPIRED, archive.append("billing", OWNER, attempt, 1, batch(0, false)));
                assertEquals("EXPIRED", archive.query("billing", attempt, 0, 10).path("state").stringValue());
                assertTrue(archive.query("billing", attempt, 0, 10).path("events").isEmpty());
            }
        }
    }

    /** 空批次也必须计入资源预算，不能通过无正文请求无限创建文件。 */
    @Test
    void testEmptyBatchesAreBoundedAndStillAllowEnd() {
        try (EmbeddedSchedulerStore store = createStore()) {
            String attempt = createAttempt(store);
            try (AttemptLogArchive archive = archive(store, clock(store, attempt), 4096)) {
                long sequence = 1;
                while (sequence <= 1000 && archive.append("billing", OWNER, attempt, sequence, batch(0, false)) == Outcome.ACCEPTED) {
                    sequence++;
                }
                assertTrue(sequence <= 1000, "空批次必须受字节或文件数限额约束");
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, sequence, batch(0, true)));
                assertEquals("ENDED", archive.query("billing", attempt, 0, 10).path("state").stringValue());
            }
        }
    }

    /** 独占目录和固定保留策略防止另一个实例覆盖既有归档。 */
    @Test
    void testDirectoryOwnershipAndRetentionRemainFixed() {
        try (EmbeddedSchedulerStore store = createStore()) {
            String attempt = createAttempt(store);
            AdjustableClock clock = clock(store, attempt);
            try (AttemptLogArchive archive = archive(store, clock, 32768)) {
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 1, batch(0, false)));
                assertError(SchedulerError.UNAVAILABLE, () -> archive(store, clock, 32768));
            }
            assertError(SchedulerError.REQUEST_CONFLICT, () -> new AttemptLogArchive(directory.resolve("logs"),
                    RETENTION.plusHours(1), 32768, 262144, store, clock, MAPPER));
            try (AttemptLogArchive archive = archive(store, clock, 32768)) {
                assertEquals("RECEIVING", archive.query("billing", attempt, 0, 10).path("state").stringValue());
            }
        }
    }

    /** 违反顺序和格式的请求不能消耗批号，也不能进入可读正文。 */
    @Test
    void testMalformedAndOutOfOrderBatchesDoNotAdvanceStream() {
        try (EmbeddedSchedulerStore store = createStore()) {
            String attempt = createAttempt(store);
            try (AttemptLogArchive archive = archive(store, clock(store, attempt), 32768)) {
                assertError(SchedulerError.STATE_CONFLICT, () -> archive.append("billing", OWNER, attempt, 2, batch(0, false)));
                ObjectNode body = batch(1, false);
                body.withArray("events").add(event(2, "outside claimed range", false));
                assertThrows(IllegalArgumentException.class, () -> archive.append("billing", OWNER, attempt, 1, body));
                ObjectNode wrongType = batch(0, false).put("finished", "false");
                assertThrows(IllegalArgumentException.class, () -> archive.append("billing", OWNER, attempt, 1, wrongType));
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 1, batch(0, true)));
                assertEquals(0, archive.query("billing", attempt, 0, 10).path("receivedCount").longValue());
            }
        }
    }

    /** 无关文件和符号链接不能成为清理对象。 */
    @Test
    void testUnknownFilesArePreserved() throws Exception {
        try (EmbeddedSchedulerStore store = createStore()) {
            String attempt = createAttempt(store);
            AdjustableClock clock = clock(store, attempt);
            try (AttemptLogArchive archive = archive(store, clock, 32768)) {
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 1, batch(0, true)));
            }
            Path unknown = directory.resolve("logs/operator-note.txt");
            Files.writeString(unknown, "keep me");
            Path outside = directory.resolve("outside.txt");
            Files.writeString(outside, "outside remains");
            Path link = directory.resolve("logs/unrelated-link");
            Files.createSymbolicLink(link, outside);
            try (AttemptLogArchive archive = archive(store, clock, 32768)) {
                clock.advance(RETENTION);
                assertEquals("EXPIRED", archive.query("billing", attempt, 0, 10).path("state").stringValue());
            }
            assertEquals("keep me", Files.readString(unknown));
            assertTrue(Files.isSymbolicLink(link));
            assertEquals("outside remains", Files.readString(outside));
        }
    }

    /** 发布前半写临时文件不属于已确认正文；重开保留前批并允许原身份继续上报。 */
    @Test
    void testPartialTemporaryBatchDoesNotReplaceAcceptedData() throws Exception {
        try (EmbeddedSchedulerStore store = createStore()) {
            String attempt = createAttempt(store);
            AdjustableClock clock = clock(store, attempt);
            ObjectNode body = batch(1, false);
            body.withArray("events").add(event(1, "confirmed", false));
            try (AttemptLogArchive archive = archive(store, clock, 32768)) {
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 1, body));
            }
            Path stream = batchFile(1).getParent();
            Files.writeString(stream.resolve("publishing.tmp"), "{\"record\":");
            try (AttemptLogArchive archive = archive(store, clock, 32768)) {
                assertEquals("confirmed", archive.query("billing", attempt, 0, 10).path("events").get(0).path("message").stringValue());
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 1, body));
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 2, batch(1, true)));
            }
        }
    }

    /** 正式文件损坏必须明确不可用，不能被当作未接收批次而覆盖。 */
    @Test
    void testCorruptedPublishedBatchIsNotOverwritten() throws Exception {
        try (EmbeddedSchedulerStore store = createStore()) {
            String attempt = createAttempt(store);
            AdjustableClock clock = clock(store, attempt);
            try (AttemptLogArchive archive = archive(store, clock, 32768)) {
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 1, batch(0, false)));
            }
            Path published = batchFile(1);
            Files.writeString(published, "{\"record\":");
            assertError(SchedulerError.UNAVAILABLE, () -> archive(store, clock, 32768));
            assertEquals("{\"record\":", Files.readString(published));
        }
    }

    /** 已发布记录的非法协议类型属于持久文件损坏，不能作为调用者格式错误漏出。 */
    @Test
    void testPublishedInvalidFieldTypeRemainsUnavailable() throws Exception {
        try (EmbeddedSchedulerStore store = createStore()) {
            String attempt = createAttempt(store);
            AdjustableClock clock = clock(store, attempt);
            try (AttemptLogArchive archive = archive(store, clock, 32768)) {
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 1, batch(0, false)));
            }
            Path published = batchFile(1);
            ObjectNode envelope = (ObjectNode) MAPPER.readTree(Files.readAllBytes(published));
            ObjectNode record = (ObjectNode) envelope.required("record");
            ((ObjectNode) record.required("body")).put("finished", "false");
            String digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(MAPPER.writeValueAsBytes(record)));
            envelope.put("sha256", digest);
            byte[] malformed = MAPPER.writeValueAsBytes(envelope);
            Files.write(published, malformed);
            assertError(SchedulerError.UNAVAILABLE, () -> archive(store, clock, 32768));
            assertArrayEquals(malformed, Files.readAllBytes(published));
        }
    }

    /** 清理水位已提交但删除尚未完成时，残存的非连续过期批次不会阻断重开。 */
    @Test
    void testInterruptedCleanupUsesDurableWatermark() throws Exception {
        try (EmbeddedSchedulerStore store = createStore()) {
            String attempt = createAttempt(store);
            AdjustableClock clock = clock(store, attempt);
            Path remaining;
            byte[] header;
            byte[] secondBatch;
            try (AttemptLogArchive archive = archive(store, clock, 32768)) {
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 1, batch(0, false)));
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 2, batch(0, true)));
                remaining = batchFile(2);
                header = Files.readAllBytes(remaining.getParent().resolve("header.json"));
                secondBatch = Files.readAllBytes(remaining);
                clock.advance(RETENTION);
                assertEquals("EXPIRED", archive.query("billing", attempt, 0, 10).path("state").stringValue());
            }
            // 用先前真实发布的字节构造“首批已删、次批与归属头尚存”的退出现场。
            Files.createDirectories(remaining.getParent());
            Files.write(remaining.getParent().resolve("header.json"), header);
            Files.write(remaining, secondBatch);
            clock.advance(RETENTION.negated());
            try (AttemptLogArchive archive = archive(store, clock, 32768)) {
                assertEquals("EXPIRED", archive.query("billing", attempt, 0, 10).path("state").stringValue());
                assertEquals(Outcome.EXPIRED, archive.append("billing", OWNER, attempt, 1, batch(0, false)));
                assertFalse(Files.exists(remaining));
            }
        }
    }

    /** 流目录刚创建、归属头尚未发布时退出，重开可清理专属临时文件并重新接受首批。 */
    @Test
    void testUnpublishedStreamHeaderCanBeRecovered() throws Exception {
        try (EmbeddedSchedulerStore store = createStore()) {
            String attempt = createAttempt(store);
            AdjustableClock clock = clock(store, attempt);
            try (AttemptLogArchive archive = archive(store, clock, 32768)) {
                assertEquals("UNKNOWN", archive.query("billing", attempt, 0, 10).path("state").stringValue());
            }
            String streamName = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(attempt.getBytes(StandardCharsets.UTF_8)));
            Path stream = Files.createDirectory(directory.resolve("logs").resolve(streamName));
            Files.writeString(stream.resolve("publishing.tmp"), "{\"record\":");
            try (AttemptLogArchive archive = archive(store, clock, 32768)) {
                assertEquals(Outcome.ACCEPTED, archive.append("billing", OWNER, attempt, 1, batch(0, true)));
                assertEquals("ENDED", archive.query("billing", attempt, 0, 10).path("state").stringValue());
            }
        }
    }

    /** 并发原批重放只保留一份正文，双方都读取同一个已确认结果。 */
    @Test
    void testConcurrentExactReplayStoresOneBatch() throws Exception {
        try (EmbeddedSchedulerStore store = createStore()) {
            String attempt = createAttempt(store);
            ObjectNode body = batch(1, true);
            body.withArray("events").add(event(1, "once", false));
            try (AttemptLogArchive archive = archive(store, clock(store, attempt), 32768);
                 var pool = Executors.newFixedThreadPool(2)) {
                CountDownLatch ready = new CountDownLatch(2);
                CountDownLatch go = new CountDownLatch(1);
                var first = pool.submit(() -> {
                    ready.countDown();
                    go.await();
                    return archive.append("billing", OWNER, attempt, 1, body);
                });
                var second = pool.submit(() -> {
                    ready.countDown();
                    go.await();
                    return archive.append("billing", OWNER, attempt, 1, body);
                });
                assertTrue(ready.await(5, TimeUnit.SECONDS));
                go.countDown();
                assertEquals(Outcome.ACCEPTED, first.get(5, TimeUnit.SECONDS));
                assertEquals(Outcome.ACCEPTED, second.get(5, TimeUnit.SECONDS));
                assertEquals(1, archive.query("billing", attempt, 0, 10).path("receivedCount").longValue());
            }
        }
    }

    private Path batchFile(long sequence) throws Exception {
        String filename = String.format(Locale.ROOT, "%020d.batch.json", sequence);
        try (var files = Files.walk(directory.resolve("logs"))) {
            return files.filter(path -> path.getFileName().toString().equals(filename)).findFirst().orElseThrow();
        }
    }

    private EmbeddedSchedulerStore createStore() {
        return EmbeddedSchedulerStore.create(directory.resolve("scheduler"), MAPPER, new SpringCronScheduleCalculator());
    }

    private String createAttempt(EmbeddedSchedulerStore store) {
        HandlerCapability capability = new HandlerCapability("logs-v1", RecoveryMode.AFTER_FAILURE);
        store.declareHandler("billing", "log-handler", capability);
        store.createJob(KEY, "log-handler", "", new ExecutionPolicy(1, RecoveryMode.AFTER_FAILURE, Duration.ZERO,
                Duration.ofMinutes(1), null), JobDefinitionState.ENABLED, new Sharding(1, Map.of()));
        store.acceptShardRun(KEY, 1, "trigger", Instant.EPOCH, null);
        return store.claimShards(new ClaimWorkRequest("billing", OWNER, "claim", Map.of("log-handler", capability), 1, true),
                Duration.ofSeconds(30)).getFirst().context().attemptId();
    }

    private AdjustableClock clock(EmbeddedSchedulerStore store, String attempt) {
        return new AdjustableClock(store.findAttempt(attempt).claimedAt());
    }

    private AttemptLogArchive archive(EmbeddedSchedulerStore store, AdjustableClock clock, long attemptBytes) {
        return new AttemptLogArchive(directory.resolve("logs"), RETENTION, attemptBytes, 262144, store, clock, MAPPER);
    }

    private static ObjectNode batch(long last, boolean finished) {
        ObjectNode body = MAPPER.createObjectNode().put("lastSequence", last).put("finished", finished);
        body.putArray("events");
        return body;
    }

    private static ObjectNode event(long sequence, String message, boolean truncated) {
        return MAPPER.createObjectNode().put("sequence", sequence).put("time", "2026-11-07T00:00:00Z")
                .put("level", "INFO").put("logger", "business.Invoice").put("message", message).put("truncated", truncated);
    }

    private static void assertError(SchedulerError error, Runnable action) {
        assertEquals(error, assertThrows(SchedulerException.class, action::run).getError());
    }
}
