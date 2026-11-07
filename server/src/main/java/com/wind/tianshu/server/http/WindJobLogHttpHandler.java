package com.wind.tianshu.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.server.logging.AttemptLogArchive;
import org.jspecify.annotations.NullMarked;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadConstraints;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * 日志副本的独立 HTTP v1 边界。读取正文、归档和响应均由有界日志线程处理，不占用调度线程等待磁盘。
 * 应用和 Worker 头是可信内网声明，执行归属由归档核对；日志结束不等于业务成功。
 * 宿主必须先停止接收并等待真实退出，再关闭归档和调度存储。
 *
 * @author wuxp
 * @since 2026-11-07
 */
@NullMarked
public final class WindJobLogHttpHandler implements HttpHandler, AutoCloseable {

    private static final String UPLOAD = "/logs/v1/attempts/";
    private static final String MANAGEMENT = "/management/v1/applications/";
    private static final int MAX_BATCH_BYTES = 65536;

    private final AttemptLogArchive archive;
    private final ThreadPoolExecutor executor = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(64), Thread.ofPlatform().name("tianshu-log-http").factory(), new ThreadPoolExecutor.AbortPolicy());
    private final ThreadPoolExecutor rejectionCloser = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(256), Thread.ofPlatform().name("tianshu-log-reject").factory(), new ThreadPoolExecutor.AbortPolicy());
    private final JsonMapper mapper = JsonMapper.builder(JsonFactory.builder()
                    .streamReadConstraints(StreamReadConstraints.builder().maxNestingDepth(8).maxStringLength(MAX_BATCH_BYTES).maxNumberLength(20).build())
                    .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build())
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();

    /** @param archive 本宿主持有的独占归档；生命周期由本处理器统一收敛 */
    public WindJobLogHttpHandler(AttemptLogArchive archive) {
        this.archive = archive;
    }

    /** 只识别管理日志资源，保持既有同源代理前缀；具体身份与参数仍在日志线程校验。 */
    public static boolean isManagementLogPath(String rawPath) {
        if (!rawPath.startsWith(MANAGEMENT)) {
            return false;
        }
        String[] parts = rawPath.substring(MANAGEMENT.length()).split("/", -1);
        return parts.length == 3 && parts[1].equals("attempt-logs");
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try {
            executor.execute(() -> process(exchange));
        } catch (RejectedExecutionException unavailable) {
            // 队列已满时不写拒绝响应；关闭可能排空尚未到达的正文，必须移出调度 HTTP 线程。
            try {
                rejectionCloser.execute(() -> closeRejected(exchange));
            } catch (RejectedExecutionException saturated) {
                // 拒绝关闭任务也只会在受控连接上限耗尽时发生；让宿主连接超时回收，不能阻塞调度线程。
            }
        }
    }

    private void process(HttpExchange exchange) {
        try (exchange) {
            try {
                dispatch(exchange);
            } catch (RequestFailure failure) {
                error(exchange, failure.status, failure.code);
            } catch (SchedulerException failure) {
                int status = switch (failure.getError()) {
                    case ACCESS_DENIED -> 403;
                    case NOT_FOUND -> 404;
                    case UNAVAILABLE -> 503;
                    case STATE_CONFLICT, REQUEST_CONFLICT, EXECUTION_EXPIRED -> 409;
                };
                error(exchange, status, failure.getError().name());
            } catch (IllegalArgumentException | JacksonException failure) {
                error(exchange, 400, "REQUEST_CONFLICT");
            } catch (RuntimeException failure) {
                error(exchange, 503, "UNAVAILABLE");
            }
        } catch (IOException disconnected) {
            // 已提交但响应丢失时，客户端必须以原批次重放，不能撤销归档或改写执行事实。
        }
    }

    private void dispatch(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getRawPath();
        if (path.startsWith(UPLOAD)) {
            method(exchange, "PUT");
            String[] parts = path.substring(UPLOAD.length()).split("/", -1);
            if (parts.length != 3 || !parts[1].equals("batches")) {
                throw new RequestFailure(404, "NOT_FOUND");
            }
            if (!WindJobManagementHttpHandler.query(exchange).isEmpty()) {
                throw new IllegalArgumentException("上报不支持查询参数");
            }
            String attempt = identity(parts[0]);
            long batch = Long.parseLong(parts[2]);
            if (batch < 1) {
                throw new IllegalArgumentException("批号必须为正数");
            }
            String application = WindJobManagementHttpHandler.identity(header(exchange, "X-Wind-Application"));
            String owner = WindJobHttpHandler.executionOwner(application, header(exchange, "X-Wind-Worker"));
            String contentType = header(exchange, "Content-Type").split(";", 2)[0].trim();
            if (!contentType.equalsIgnoreCase("application/json")) {
                throw new RequestFailure(415, "REQUEST_CONFLICT");
            }
            byte[] bytes = exchange.getRequestBody().readNBytes(MAX_BATCH_BYTES + 1);
            if (bytes.length > MAX_BATCH_BYTES) {
                throw new RequestFailure(413, "REQUEST_CONFLICT");
            }
            JsonNode body = mapper.readTree(bytes);
            if (body == null || !body.isObject()) {
                throw new IllegalArgumentException("日志请求必须为对象");
            }
            switch (archive.append(application, owner, attempt, batch, body)) {
                case LIMITED -> error(exchange, 429, "LOG_LIMIT");
                case EXPIRED -> error(exchange, 410, "LOG_EXPIRED");
                case ACCEPTED -> success(exchange, mapper.createObjectNode().put("attemptId", attempt).put("batchSequence", batch));
            }
            return;
        }
        if (!isManagementLogPath(path)) {
            throw new RequestFailure(404, "NOT_FOUND");
        }
        method(exchange, "GET");
        String[] parts = path.substring(MANAGEMENT.length()).split("/", -1);
        var query = WindJobManagementHttpHandler.query(exchange);
        if (!Set.of("afterSequence", "limit").containsAll(query.keySet())) {
            throw new IllegalArgumentException("日志查询参数不支持");
        }
        long after = Long.parseLong(query.getOrDefault("afterSequence", "0"));
        int limit = Integer.parseInt(query.getOrDefault("limit", "50"));
        success(exchange, archive.query(identity(parts[0]), identity(parts[2]), after, limit));
    }

    private static String identity(String raw) {
        return WindJobManagementHttpHandler.identity(WindJobManagementHttpHandler.decode(raw));
    }

    private static String header(HttpExchange exchange, String name) {
        var values = exchange.getRequestHeaders().get(name);
        if (values == null || values.size() != 1 || values.getFirst().isBlank()) {
            throw new IllegalArgumentException("缺少唯一的请求头");
        }
        return values.getFirst();
    }

    private static void method(HttpExchange exchange, String expected) {
        if (!exchange.getRequestMethod().equals(expected)) {
            exchange.getResponseHeaders().set("Allow", expected);
            throw new RequestFailure(405, "REQUEST_CONFLICT");
        }
    }

    private void success(HttpExchange exchange, JsonNode result) throws IOException {
        respond(exchange, 200, mapper.createObjectNode().put("version", 1).set("result", result));
    }

    private void error(HttpExchange exchange, int status, String error) throws IOException {
        respond(exchange, status, mapper.createObjectNode().put("version", 1).put("error", error));
    }

    private void respond(HttpExchange exchange, int status, JsonNode body) throws IOException {
        byte[] bytes = mapper.writeValueAsBytes(body);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    /** 拒绝后续日志请求；已受理的有限队列继续处理。 */
    public void shutdown() {
        executor.shutdown();
        rejectionCloser.shutdown();
    }

    /** 等待实际日志任务退出；超时返回 false，不释放目录独占。 */
    public boolean awaitTermination(Duration timeout) throws InterruptedException {
        long budget = timeout.toNanos();
        long startedAt = System.nanoTime();
        if (!executor.awaitTermination(budget, TimeUnit.NANOSECONDS)) {
            return false;
        }
        long remaining = Math.max(0L, budget - (System.nanoTime() - startedAt));
        return rejectionCloser.awaitTermination(remaining, TimeUnit.NANOSECONDS);
    }

    /** 只有处理线程全部退出才释放归档；调用方可在超时后再次收敛。 */
    @Override
    public void close() {
        shutdown();
        if (!executor.isTerminated()) {
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "日志请求仍在处理，归档保持占用");
        }
        if (!rejectionCloser.isTerminated()) {
            throw new SchedulerException(SchedulerError.UNAVAILABLE, "日志拒绝连接仍在关闭，归档保持占用");
        }
        archive.close();
    }

    private static void closeRejected(HttpExchange exchange) {
        try {
            exchange.close();
        } catch (RuntimeException ignored) {
            // 连接已由 HTTP 容器回收；拒绝路径不再回写日志，避免递归采集。
        }
    }

    private static final class RequestFailure extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final int status;
        private final String code;

        private RequestFailure(int status, String code) {
            this.status = status;
            this.code = code;
        }
    }
}
