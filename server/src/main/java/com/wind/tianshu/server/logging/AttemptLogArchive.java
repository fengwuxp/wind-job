package com.wind.tianshu.server.logging;

import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.spi.AttemptOwnerLookup;
import com.wind.tianshu.spi.SchedulerStore;
import com.wind.tianshu.spi.ShardedJobStore;
import com.wind.tianshu.spi.model.AttemptOwner;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * 按原 Attempt 归属保存有界日志副本；日志确认与业务执行结果分别解释。
 *
 * @author wuxp
 * @since 2026-11-07
 */
@NullMarked
public final class AttemptLogArchive implements AutoCloseable {

    private static final int MAX_BATCH_BYTES = 65536;

    private static final int MAX_BATCHES = 128;

    private static final int MAX_STREAMS = 1024;

    private static final int MAX_FILES = 16384;

    private static final int CONTROL_BYTES = 1024;

    private static final int ROOT_BYTES = 2048;

    private final Path directory;

    private final Duration retention;

    private final long maxAttemptBytes;

    private final long maxTotalBytes;

    private final AttemptOwnerLookup owners;

    private final Clock clock;

    private final JsonMapper mapper;

    private final Map<String, Stream> streams = new HashMap<>();

    private @Nullable FileChannel ownership;

    private @Nullable FileLock lock;

    private Instant expiredThrough = Instant.MIN;

    private long unrelatedBytes;

    private int unrelatedFiles;

    private boolean failed;

    private boolean closed;

    /**
     * 日志批次的接收结果；限额与过期均不表示业务失败。
     *
     * @author wuxp
     * @since 2026-11-07
     */
    public enum Outcome {
        ACCEPTED, LIMITED, EXPIRED
    }

    /** 保留已有 Java 入口。存储归属与日志文件分别管理。 */
    public AttemptLogArchive(Path directory, Duration retention, long maxAttemptBytes, long maxTotalBytes,
                             SchedulerStore store, Clock clock, JsonMapper mapper) {
        this(directory, retention, maxAttemptBytes, maxTotalBytes, (ShardedJobStore) store, clock, mapper);
    }

    /** 创建或恢复独占归档目录。只借用存储的原始归属查询，存储的生命周期由宿主管理。 */
    public AttemptLogArchive(Path directory, Duration retention, long maxAttemptBytes, long maxTotalBytes,
                             ShardedJobStore store, Clock clock, JsonMapper mapper) {
        if (retention.isZero() || retention.isNegative() || maxAttemptBytes < 2048 || maxTotalBytes < ROOT_BYTES
                || maxAttemptBytes > maxTotalBytes - ROOT_BYTES) {
            throw new IllegalArgumentException("日志保留期和预算不合法");
        }
        this.directory = directory.toAbsolutePath().normalize();
        this.retention = retention;
        this.maxAttemptBytes = maxAttemptBytes;
        this.maxTotalBytes = maxTotalBytes;
        this.owners = store instanceof AttemptOwnerLookup lookup ? lookup : new StoreAttemptOwnerLookup(store);
        this.clock = clock;
        this.mapper = mapper;
        try {
            if (Files.isSymbolicLink(this.directory)) {
                throw new IOException("日志根目录不能为符号链接");
            }
            Files.createDirectories(this.directory);
            Path ownershipPath = this.directory.resolve("archive.lock");
            if (Files.isSymbolicLink(ownershipPath)) {
                throw new IOException("日志锁不能为符号链接");
            }
            ownership = FileChannel.open(ownershipPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            lock = ownership.tryLock();
            if (lock == null) {
                throw new IOException("日志目录已被占用");
            }
            restore();
        } catch (IOException | RuntimeException failure) {
            closeOnFailure(failure);
            if (failure instanceof SchedulerException schedulerFailure) {
                throw schedulerFailure;
            }
            throw unavailable(failure);
        }
    }

    /** 原批重放必须保持完整内容，迟到日志仍校验原执行归属。 */
    public synchronized Outcome append(String application, String executionOwner, String attemptId, long batchSequence, JsonNode body) {
        ensureAvailable();
        if (batchSequence < 1) {
            throw new IllegalArgumentException("批次序号必须为正数");
        }
        ObjectNode normalized = normalize(body);
        try {
            Stream stream = resolve(application, attemptId);
            if (!stream.header.path("workerId").stringValue().equals(executionOwner)) {
                throw new SchedulerException(SchedulerError.ACCESS_DENIED, "日志执行归属不匹配");
            }
            cleanup();
            if (expired(stream)) {
                advanceWatermark();
                return Outcome.EXPIRED;
            }
            if (batchSequence <= stream.batches.size()) {
                JsonNode prior = readRecord(stream.batches.get((int) batchSequence - 1));
                if (!Arrays.equals(mapper.writeValueAsBytes(prior.path("body")), mapper.writeValueAsBytes(normalized))) {
                    throw conflict("原批次内容不同");
                }
                return Outcome.ACCEPTED;
            }
            if (stream.finished || batchSequence != stream.batches.size() + 1L) {
                throw new SchedulerException(SchedulerError.STATE_CONFLICT, "日志批次顺序或结束状态冲突");
            }
            validateProgress(stream, normalized);
            boolean control = normalized.path("finished").booleanValue() && normalized.path("events").isEmpty();
            ObjectNode record = mapper.createObjectNode().put("batchSequence", batchSequence);
            record.set("body", normalized);
            byte[] bytes = encoded(record);
            if (!streams.containsKey(attemptId)) {
                byte[] header = encoded(stream.header);
                if (streams.size() >= MAX_STREAMS || usedFiles() + 4 >= MAX_FILES
                        || chargedBytes() > maxTotalBytes - header.length - CONTROL_BYTES
                        || header.length + CONTROL_BYTES > maxAttemptBytes) {
                    return Outcome.LIMITED;
                }
                Files.createDirectory(stream.path);
                sync(directory);
                publish(stream.path.resolve("header.json"), header);
                stream.bytes = header.length;
                streams.put(attemptId, stream);
            }
            if (!control && (stream.limited || stream.batches.size() >= MAX_BATCHES
                    || usedFiles() + 3 >= MAX_FILES || stream.charge() > maxAttemptBytes - bytes.length
                    || chargedBytes() > maxTotalBytes - bytes.length)) {
                markLimited(stream);
                return Outcome.LIMITED;
            }
            if (control && (bytes.length > CONTROL_BYTES - stream.controlBytes || usedFiles() + 1 >= MAX_FILES)) {
                markLimited(stream);
                return Outcome.LIMITED;
            }
            Path batch = stream.path.resolve(String.format(Locale.ROOT, "%020d.batch.json", batchSequence));
            publish(batch, bytes);
            accept(stream, batch, normalized, bytes.length);
            return Outcome.ACCEPTED;
        } catch (IOException failure) {
            failed = true;
            throw unavailable(failure);
        }
    }

    /** 按事件序号续读；覆盖未知或不可用不得伪装为已完整的空日志。 */
    public synchronized ObjectNode query(String application, String attemptId, long afterSequence, int limit) {
        ensureAvailable();
        if (afterSequence < 0 || limit < 1 || limit > 100) {
            throw new IllegalArgumentException("日志分页参数不合法");
        }
        try {
            Stream stream = resolve(application, attemptId);
            cleanup();
            boolean expired = expired(stream);
            if (expired) {
                advanceWatermark();
            }
            ObjectNode result = mapper.createObjectNode();
            for (String name : List.of("application", "jobName", "runId", "workItemId", "attemptId", "expiresAt")) {
                result.set(name, stream.header.required(name));
            }
            String state = "UNKNOWN";
            if (expired) {
                state = "EXPIRED";
            } else if (streams.containsKey(attemptId)) {
                state = stream.finished ? "ENDED" : "RECEIVING";
            }
            result.put("state", state).put("limited", stream.limited && !expired);
            var events = result.putArray("events");
            long last = 0;
            long received = 0;
            long truncated = 0;
            long cursor = afterSequence;
            boolean more = false;
            int pageBytes = 0;
            if (!expired && streams.containsKey(attemptId)) {
                last = stream.lastSequence;
                received = stream.receivedCount;
                truncated = stream.truncatedCount;
                for (Path batch : stream.batches) {
                    for (JsonNode event : readRecord(batch).path("body").path("events")) {
                        if (event.path("sequence").longValue() <= afterSequence) {
                            continue;
                        }
                        int bytes = mapper.writeValueAsBytes(event).length;
                        if (events.size() == limit || pageBytes + bytes > 250 * 1024) {
                            more = true;
                            break;
                        }
                        events.add(event);
                        pageBytes += bytes;
                        cursor = event.path("sequence").longValue();
                    }
                    if (more) {
                        break;
                    }
                }
                if (!more) {
                    cursor = Math.max(cursor, last);
                }
            }
            return result.put("nextAfterSequence", cursor).put("hasMore", more).put("lastSequence", last)
                    .put("receivedCount", received).put("droppedCount", last - received).put("truncatedCount", truncated);
        } catch (IOException failure) {
            failed = true;
            throw unavailable(failure);
        }
    }

    /** 释放本实例持有的日志目录资源，不修改调度存储。 */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        try {
            if (ownership != null) {
                // Channel 关闭同时释放锁，避免单独 release 失败后遗漏文件句柄清理。
                ownership.close();
            }
        } catch (IOException failure) {
            throw unavailable(failure);
        }
    }

    private void restore() throws IOException {
        Path policy = directory.resolve("archive.json");
        List<Path> entries = children(directory);
        if (Files.exists(policy, LinkOption.NOFOLLOW_LINKS)) {
            JsonNode root = readRecord(policy);
            fields(root, "version", "retention", "expiredThrough");
            if (root.path("version").intValue() != 1 || !retention.toString().equals(root.path("retention").stringValue())) {
                throw new SchedulerException(SchedulerError.REQUEST_CONFLICT, "日志归档保留策略不兼容");
            }
            expiredThrough = Instant.parse(root.path("expiredThrough").stringValue());
        } else {
            if (entries.stream().anyMatch(path -> path.getFileName().toString().matches("[0-9a-f]{64}"))) {
                throw new IOException("已有归档缺少保留策略");
            }
            removeTemporary(directory);
            publish(policy, encoded(policy()));
        }
        removeTemporary(directory);
        for (Path entry : entries) {
            String name = entry.getFileName().toString();
            if (Set.of("archive.json", "archive.lock", "publishing.tmp").contains(name)) {
                continue;
            }
            if (name.matches("[0-9a-f]{64}") && Files.isDirectory(entry, LinkOption.NOFOLLOW_LINKS)
                    && Files.exists(entry.resolve("header.json"), LinkOption.NOFOLLOW_LINKS)) {
                if (streams.size() >= MAX_STREAMS) {
                    throw new IOException("归档流数超限");
                }
                Stream stream;
                try {
                    stream = restoreStream(entry);
                } catch (RuntimeException failure) {
                    throw new IOException("归档流内容损坏", failure);
                }
                if (streams.put(stream.header.path("attemptId").stringValue(), stream) != null) {
                    throw new IOException("归档执行身份重复");
                }
                if (usedFiles() > MAX_FILES) {
                    throw new IOException("归档文件总数超限");
                }
            } else if (name.matches("[0-9a-f]{64}") && Files.isDirectory(entry, LinkOption.NOFOLLOW_LINKS)) {
                List<Path> remaining = children(entry);
                if (remaining.stream().allMatch(path -> path.getFileName().toString().equals("publishing.tmp"))) {
                    removeTemporary(entry);
                    Files.delete(entry);
                    sync(directory);
                } else {
                    if (remaining.stream().anyMatch(path -> path.getFileName().toString().matches("[0-9]{20}\\.batch\\.json")
                            || path.getFileName().toString().equals("limited.json"))) {
                        throw new IOException("已发布归档缺少归属头");
                    }
                    accountUnrelated(entry);
                }
            } else {
                accountUnrelated(entry);
            }
        }
        cleanup();
    }

    private Stream restoreStream(Path path) throws IOException {
        JsonNode header = readRecord(path.resolve("header.json"));
        fields(header, "application", "jobName", "runId", "workItemId", "attemptId", "workerId", "claimedAt", "expiresAt");
        if (!validHeaderIdentity(header)) {
            throw new IOException("归档身份损坏");
        }
        Instant claimed = Instant.parse(header.path("claimedAt").stringValue());
        if (!claimed.plus(retention).equals(Instant.parse(header.path("expiresAt").stringValue()))
                || !path.getFileName().toString().equals(digest(header.path("attemptId").stringValue().getBytes(StandardCharsets.UTF_8)))) {
            throw new IOException("归档身份或保留锚点损坏");
        }
        Stream stream = new Stream(path, (ObjectNode) header);
        stream.bytes = Files.size(path.resolve("header.json"));
        removeTemporary(path);
        List<Path> entries = children(path);
        boolean expired = expired(stream);
        List<Path> batches = new ArrayList<>();
        for (Path entry : entries) {
            String name = entry.getFileName().toString();
            if (name.equals("header.json")) {
                continue;
            }
            if (name.equals("limited.json")) {
                requireRegular(entry);
                if (!expired) {
                    JsonNode limited = readRecord(entry);
                    if (!limited.equals(mapper.createObjectNode().put("limited", true))) {
                        throw new IOException("限额记录损坏");
                    }
                }
                stream.limited = true;
                stream.controlBytes += (int) Files.size(entry);
                stream.bytes += Files.size(entry);
            } else if (name.matches("[0-9]{20}\\.batch\\.json")) {
                requireRegular(entry);
                batches.add(entry);
            } else {
                accountUnrelated(entry);
            }
        }
        if (batches.size() > MAX_BATCHES + 1) {
            throw new IOException("归档批次数超限");
        }
        batches.sort(Comparator.comparing(pathEntry -> pathEntry.getFileName().toString()));
        if (expired) {
            // 水位已经排除这些正文，清理中断后剩余批次可以不连续；不能因此阻断恢复清理。
            stream.batches.addAll(batches);
            return stream;
        }
        for (Path batch : batches) {
            JsonNode record = readRecord(batch);
            fields(record, "batchSequence", "body");
            long sequence = positiveLong(record.path("batchSequence"));
            if (stream.finished || sequence != stream.batches.size() + 1L
                    || !batch.getFileName().toString().equals(String.format(Locale.ROOT, "%020d.batch.json", sequence))) {
                throw new IOException("归档批次顺序损坏");
            }
            ObjectNode body = normalize(record.required("body"));
            validateProgress(stream, body);
            accept(stream, batch, body, Files.size(batch));
        }
        return stream;
    }

    private Stream resolve(String application, String attemptId) {
        if (!validIdentity(application) || !validIdentity(attemptId)) {
            throw new IllegalArgumentException("日志身份不合法");
        }
        Stream stream = streams.get(attemptId);
        if (stream != null) {
            if (!stream.header.path("application").stringValue().equals(application)) {
                throw new SchedulerException(SchedulerError.ACCESS_DENIED, "日志应用范围不匹配");
            }
            return stream;
        }
        AttemptOwner owner = owners.findAttemptOwner(attemptId);
        if (owner == null) {
            throw new SchedulerException(SchedulerError.NOT_FOUND, "执行归属不存在");
        }
        if (!attemptId.equals(owner.attemptId())) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "执行归属与尝试标识不一致");
        }
        if (!application.equals(owner.jobKey().application())) {
            throw new SchedulerException(SchedulerError.ACCESS_DENIED, "日志应用范围不匹配");
        }
        ObjectNode header = mapper.createObjectNode().put("application", application).put("jobName", owner.jobKey().name())
                .put("runId", owner.runId()).put("workItemId", owner.workItemId()).put("attemptId", attemptId)
                .put("workerId", owner.workerId()).put("claimedAt", owner.claimedAt().toString())
                .put("expiresAt", owner.claimedAt().plus(retention).toString());
        if (!validHeaderIdentity(header)) {
            throw new SchedulerException(SchedulerError.STATE_CONFLICT, "原执行归属无法用于日志归档");
        }
        return new Stream(directory.resolve(digest(attemptId.getBytes(StandardCharsets.UTF_8))), header);
    }

    private ObjectNode normalize(JsonNode body) {
        fields(body, "events", "lastSequence", "finished");
        JsonNode events = body.required("events");
        long last = nonnegativeLong(body.required("lastSequence"));
        if (!events.isArray() || events.size() > 128 || !body.path("finished").isBoolean()) {
            throw new IllegalArgumentException("日志批次格式不合法");
        }
        ObjectNode normalized = mapper.createObjectNode();
        var items = normalized.putArray("events");
        long previous = 0;
        for (JsonNode event : events) {
            fields(event, "sequence", "time", "level", "logger", "message", "truncated");
            long sequence = positiveLong(event.required("sequence"));
            if (sequence <= previous || sequence > last || !event.path("truncated").isBoolean()) {
                throw new IllegalArgumentException("日志事件顺序不合法");
            }
            for (String field : List.of("time", "level", "logger", "message")) {
                if (!event.path(field).isString()) {
                    throw new IllegalArgumentException("日志事件文本不合法");
                }
            }
            String level = event.path("level").stringValue();
            String logger = event.path("logger").stringValue();
            String message = event.path("message").stringValue();
            if (!Set.of("TRACE", "DEBUG", "INFO", "WARN", "ERROR").contains(level)
                    || logger.length() > 256 || message.getBytes(StandardCharsets.UTF_8).length > 8192) {
                throw new IllegalArgumentException("日志事件超出范围");
            }
            Instant time;
            try {
                time = Instant.parse(event.path("time").stringValue());
            } catch (RuntimeException failure) {
                throw new IllegalArgumentException("日志事件时间不合法", failure);
            }
            items.add(mapper.createObjectNode().put("sequence", sequence).put("time", time.toString())
                    .put("level", level).put("logger", logger).put("message", message)
                    .put("truncated", event.path("truncated").booleanValue()));
            previous = sequence;
        }
        normalized.put("lastSequence", last).put("finished", body.path("finished").booleanValue());
        if (mapper.writeValueAsBytes(normalized).length > MAX_BATCH_BYTES) {
            throw new IllegalArgumentException("日志批次超出字节上限");
        }
        return normalized;
    }

    private static void validateProgress(Stream stream, JsonNode body) {
        if (body.path("lastSequence").longValue() < stream.lastSequence) {
            throw conflict("已观察事件序号不能回退");
        }
        JsonNode events = body.path("events");
        if (!events.isEmpty() && events.get(0).path("sequence").longValue() <= stream.lastSequence) {
            throw conflict("事件已属于先前批次");
        }
    }

    private static void accept(Stream stream, Path path, JsonNode body, long bytes) {
        stream.batches.add(path);
        stream.bytes += bytes;
        stream.lastSequence = body.path("lastSequence").longValue();
        stream.finished = body.path("finished").booleanValue();
        for (JsonNode event : body.path("events")) {
            stream.receivedCount++;
            if (event.path("truncated").booleanValue()) {
                stream.truncatedCount++;
            }
        }
        if (stream.finished && body.path("events").isEmpty()) {
            stream.controlBytes += (int) bytes;
        }
    }

    private void markLimited(Stream stream) throws IOException {
        if (!stream.limited) {
            byte[] bytes = encoded(mapper.createObjectNode().put("limited", true));
            publish(stream.path.resolve("limited.json"), bytes);
            stream.bytes += bytes.length;
            stream.controlBytes += bytes.length;
            stream.limited = true;
        }
    }

    private void cleanup() throws IOException {
        List<Stream> expired = streams.values().stream().filter(this::expired).toList();
        if (expired.isEmpty()) {
            return;
        }
        advanceWatermark();
        for (Stream stream : expired) {
            for (Path batch : stream.batches) {
                deleteOwned(batch);
            }
            if (stream.limited) {
                deleteOwned(stream.path.resolve("limited.json"));
            }
            deleteOwned(stream.path.resolve("header.json"));
            sync(stream.path);
            if (children(stream.path).isEmpty()) {
                Files.delete(stream.path);
                sync(directory);
            }
            streams.remove(stream.header.path("attemptId").stringValue());
        }
    }

    private boolean expired(Stream stream) {
        Instant claimed = Instant.parse(stream.header.path("claimedAt").stringValue());
        return !claimed.isAfter(expiredThrough) || !clock.instant().isBefore(claimed.plus(retention));
    }

    private void advanceWatermark() throws IOException {
        Instant cutoff = clock.instant().minus(retention);
        if (cutoff.isAfter(expiredThrough)) {
            Instant previous = expiredThrough;
            expiredThrough = cutoff;
            try {
                publish(directory.resolve("archive.json"), encoded(policy()));
            } catch (IOException failure) {
                expiredThrough = previous;
                throw failure;
            }
        }
    }

    private ObjectNode policy() {
        return mapper.createObjectNode().put("version", 1).put("retention", retention.toString())
                .put("expiredThrough", expiredThrough.toString());
    }

    private long chargedBytes() {
        long bytes = ROOT_BYTES + unrelatedBytes;
        for (Stream stream : streams.values()) {
            bytes = Math.addExact(bytes, stream.charge());
        }
        return bytes;
    }

    private int usedFiles() {
        int count = 2 + unrelatedFiles;
        for (Stream stream : streams.values()) {
            count += 3 + stream.batches.size();
        }
        return count;
    }

    private void accountUnrelated(Path path) throws IOException {
        if (++unrelatedFiles > MAX_FILES) {
            throw new IOException("日志目录条目过多");
        }
        if (Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
            unrelatedBytes = Math.addExact(unrelatedBytes, Files.size(path));
        }
    }

    private List<Path> children(Path path) throws IOException {
        List<Path> result = new ArrayList<>();
        try (var entries = Files.newDirectoryStream(path)) {
            for (Path entry : entries) {
                if (result.size() >= MAX_FILES) {
                    throw new IOException("日志目录条目超限");
                }
                result.add(entry);
            }
        }
        return result;
    }

    private byte[] encoded(JsonNode record) {
        ObjectNode envelope = mapper.createObjectNode();
        envelope.set("record", record);
        envelope.put("sha256", digest(mapper.writeValueAsBytes(record)));
        return mapper.writeValueAsBytes(envelope);
    }

    private JsonNode readRecord(Path path) throws IOException {
        requireRegular(path);
        if (Files.size(path) > MAX_BATCH_BYTES + 1024L) {
            throw new IOException("归档文件类型或长度不合法");
        }
        try {
            byte[] bytes;
            try (var input = Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS)) {
                bytes = input.readNBytes(MAX_BATCH_BYTES + 1025);
            }
            if (bytes.length > MAX_BATCH_BYTES + 1024) {
                throw new IOException("归档文件超出读取上限");
            }
            JsonNode envelope = mapper.readTree(bytes);
            fields(envelope, "record", "sha256");
            JsonNode record = envelope.required("record");
            if (!digest(mapper.writeValueAsBytes(record)).equals(envelope.path("sha256").stringValue())
                    || !Arrays.equals(bytes, encoded(record))) {
                throw new IOException("归档内容校验失败");
            }
            return record;
        } catch (RuntimeException failure) {
            throw new IOException("归档内容无法解析", failure);
        }
    }

    private void publish(Path target, byte[] bytes) throws IOException {
        Path temporary = target.getParent().resolve("publishing.tmp");
        try (FileChannel channel = FileChannel.open(temporary, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            channel.force(true);
        }
        if (Files.exists(target, LinkOption.NOFOLLOW_LINKS) && !target.equals(directory.resolve("archive.json"))) {
            throw new IOException("不可变归档文件已存在");
        }
        if (Files.isSymbolicLink(target)) {
            throw new IOException("归档目标不能为符号链接");
        }
        Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        sync(target.getParent());
    }

    private static void sync(Path directory) throws IOException {
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    private static void removeTemporary(Path directory) throws IOException {
        Path temporary = directory.resolve("publishing.tmp");
        if (Files.exists(temporary, LinkOption.NOFOLLOW_LINKS)) {
            deleteOwned(temporary);
            sync(directory);
        }
    }

    private static void deleteOwned(Path path) throws IOException {
        requireRegular(path);
        Files.delete(path);
    }

    private static void requireRegular(Path path) throws IOException {
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("归档对象不是普通文件");
        }
    }

    private static String digest(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException("JDK 缺少 SHA-256", failure);
        }
    }

    private static void fields(@Nullable JsonNode node, String... names) {
        if (node == null || !node.isObject() || !Set.copyOf(node.propertyNames()).equals(Set.of(names))) {
            throw new IllegalArgumentException("日志字段缺失或不支持");
        }
    }

    private static long nonnegativeLong(JsonNode value) {
        if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() < 0) {
            throw new IllegalArgumentException("日志序号不合法");
        }
        return value.longValue();
    }

    private static long positiveLong(JsonNode value) {
        long result = nonnegativeLong(value);
        if (result == 0) {
            throw new IllegalArgumentException("日志序号必须为正数");
        }
        return result;
    }

    private static boolean validHeaderIdentity(JsonNode header) {
        for (String name : List.of("application", "jobName", "runId", "workItemId", "attemptId", "workerId")) {
            JsonNode value = header.path(name);
            if (!value.isString() || !validIdentity(value.stringValue())) {
                return false;
            }
        }
        return true;
    }

    private static boolean validIdentity(String value) {
        return !value.isBlank() && value.length() <= 512;
    }

    private void ensureAvailable() {
        if (failed || closed) {
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "日志归档已关闭或需重新打开核对");
        }
    }

    private void closeOnFailure(Throwable failure) {
        try {
            close();
        } catch (RuntimeException closeFailure) {
            failure.addSuppressed(closeFailure);
        }
    }

    private static SchedulerException conflict(String detail) {
        return new SchedulerException(SchedulerError.REQUEST_CONFLICT, detail);
    }

    private static SchedulerException unavailable(Throwable failure) {
        return new SchedulerException(SchedulerError.UNAVAILABLE, "日志归档结果未确认，需关闭重开核对", failure);
    }

    /**
     * 一个已核对归属的有界流；只保存批次位置和计数，不缓存全部日志正文。
     *
     * @author wuxp
     * @since 2026-11-07
     */
    private static final class Stream {

        private final Path path;

        private final ObjectNode header;

        private final List<Path> batches = new ArrayList<>();

        private long bytes;

        private int controlBytes;

        private long lastSequence;

        private long receivedCount;

        private long truncatedCount;

        private boolean finished;

        private boolean limited;

        private Stream(Path path, ObjectNode header) {
            this.path = path;
            this.header = header;
        }

        private long charge() {
            return bytes + Math.max(0, CONTROL_BYTES - controlBytes);
        }
    }
}
