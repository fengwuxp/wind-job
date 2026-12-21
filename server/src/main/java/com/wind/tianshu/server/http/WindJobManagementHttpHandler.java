package com.wind.tianshu.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.wind.tianshu.WindJobScheduler;
import com.wind.tianshu.WindJobManagement;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.MisfirePolicy;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.enums.WorkItemResolutionAction;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.query.JobRunQuery;
import com.wind.tianshu.model.JobSchedule;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.server.ScanObservation;
import com.wind.tianshu.model.request.CancelJobRunRequest;
import com.wind.tianshu.model.request.ChangeJobStateRequest;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.model.request.RerunJobRequest;
import com.wind.tianshu.model.request.UpdateJobRequest;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadConstraints;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.core.json.JsonWriteFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/**
 * 可信内网的管理 HTTP v1，提供任务治理、持久明细和 Worker 最近上报查询，默认不鉴权。
 * 应用路径是声明范围；复核 Run/工作归属不构成身份认证。所有调度语义交给 WindJobManagement。
 * 列表使用排他游标，默认 50、最多 100 条；HTTP 创建及重跑选择最多 1024 片，请求与响应各不超过 1 MiB。
 * 标识限 256 个 UTF-16 单元，Worker 归属游标限 512，均须为合法 Unicode；业务参数原文保留。
 *
 * @author wuxp
 * @since 2026-11-02
 */
@NullMarked
public final class WindJobManagementHttpHandler implements HttpHandler {

    private static final String PREFIX = "/management/v1/applications/";

    private static final int MAX_MESSAGE_BYTES = 1024 * 1024;

    private static final int MAX_SHARD_COUNT = 1024;

    private final WindJobManagement scheduler;

    private final @Nullable Supplier<Map<String, ScanObservation>> scans;

    private final JsonMapper mapper = JsonMapper.builder(JsonFactory.builder()
                    .streamReadConstraints(StreamReadConstraints.builder().maxNestingDepth(32)
                            .maxStringLength(MAX_MESSAGE_BYTES).maxNumberLength(20).build())
                    .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build())
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(JsonWriteFeature.ESCAPE_NON_ASCII).build();

    /**
     * @param scheduler 已装配的管理能力；宿主负责可信网络范围和请求生命周期
     */
    public WindJobManagementHttpHandler(WindJobScheduler scheduler) {
        this(scheduler, null);
    }

    /** 保留已有 Java 构造签名，HTTP 只调用正式分片协议。 */
    public WindJobManagementHttpHandler(WindJobScheduler scheduler, @Nullable Supplier<Map<String, ScanObservation>> scans) {
        this((WindJobManagement) scheduler, scans);
    }

    /** 使用正式分片协议，不需要配置旧 Java 调用能力。 */
    public WindJobManagementHttpHandler(WindJobManagement scheduler) {
        this(scheduler, null);
    }

    /**
     * @param scheduler 已装配的管理能力，默认可信内网
     * @param scans 可选的本实例扫描快照读取器；应只读内存且不阻塞，缺省不提供扫描诊断资源
     */
    public WindJobManagementHttpHandler(WindJobManagement scheduler, @Nullable Supplier<Map<String, ScanObservation>> scans) {
        this.scheduler = scheduler;
        this.scans = scans;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            try {
                Result result = dispatch(exchange);
                respond(exchange, result.status(), Map.of("version", 1, "result", result.value()));
            } catch (HttpFailure failure) {
                respondError(exchange, failure.status, failure.error);
            } catch (SchedulerException failure) {
                respondError(exchange, status(failure.getError()), failure.getError());
            } catch (IllegalArgumentException | DateTimeException | ArithmeticException failure) {
                respondError(exchange, 400, SchedulerError.REQUEST_CONFLICT);
            } catch (RuntimeException failure) {
                respondError(exchange, 503, SchedulerError.UNAVAILABLE);
            }
        }
    }

    private Result dispatch(HttpExchange exchange) throws IOException {
        if (exchange.getRequestURI().getRawPath().equals("/management/v1/server/scans")) {
            if (scans == null) {
                throw new HttpFailure(404, SchedulerError.NOT_FOUND);
            }
            method(exchange, "GET");
            queryFields(query(exchange));
            return new Result(200, scans.get());
        }
        String[] path = path(exchange);
        Map<String, String> query = query(exchange);
        String application = identity(path[0]);
        if (path[1].equals("workers")) {
            method(exchange, "GET");
            queryFields(query, "afterWorkerId", "limit");
            String after = query.get("afterWorkerId");
            return new Result(200, scheduler.queryWorkers(application, after == null ? null : identity(after, 512), limit(query)));
        }
        if (path.length == 2) {
            method(exchange, "GET", "POST");
            if (exchange.getRequestMethod().equals("POST")) {
                queryFields(query);
                JsonNode body = body(exchange);
                fields(body, "name", "spec", "initialState");
                JobKey key = new JobKey(application, identity(string(body, "name")));
                JobSpec spec = spec(body.required("spec"));
                JobDefinitionState state = JobDefinitionState.valueOf(string(body, "initialState"));
                if (state == JobDefinitionState.RETIRED) {
                    throw new IllegalArgumentException("不能直接创建退役定义");
                }
                // 创建接口本身幂等，不在事务外先查询并猜测本次是否新建。
                return new Result(200, scheduler.createJob(key, spec, state));
            }
            queryFields(query, "afterName", "limit");
            return new Result(200, scheduler.queryJobs(application, cursor(query, "afterName"), limit(query)));
        }
        JobKey key = new JobKey(application, identity(path[2]));
        if (path.length == 3) {
            method(exchange, "GET");
            queryFields(query);
            return new Result(200, required(scheduler.findJob(key)));
        }
        if (path.length == 4 && !path[3].equals("runs")) {
            return governJob(exchange, key, path[3], query);
        }
        if (path.length == 4) {
            method(exchange, "GET", "POST");
            if (exchange.getRequestMethod().equals("POST")) {
                queryFields(query);
                JsonNode body = body(exchange);
                fields(body, "requestId", "parameters");
                String requestId = identity(string(body, "requestId"));
                String parameters = nullableString(body.required("parameters"));
                return new Result(202, scheduler.triggerJob(key, requestId, parameters));
            }
            if (query.containsKey("order")) {
                return recentRuns(key, query);
            }
            queryFields(query, "afterRunId", "limit");
            String after = cursor(query, "afterRunId");
            int count = limit(query);
            required(scheduler.findJob(key));
            return new Result(200, scheduler.queryRuns(key, after, count));
        }
        if (path.length == 6 && path[5].equals("cancellations")) {
            return cancellations(exchange, key, identity(path[4]), query);
        }
        String runId = identity(path[4]);
        if (path.length == 6 && path[5].equals("reruns")) {
            return rerun(exchange, key, runId, query);
        }
        if (path.length == 6 && path[5].equals("rerun")) {
            method(exchange, "GET");
            queryFields(query);
            run(key, runId);
            return new Result(200, required(scheduler.findRunRerun(runId)));
        }
        if (path.length == 8 && path[7].equals("resolutions")) {
            return resolutions(exchange, key, runId, identity(path[6]), query);
        }
        method(exchange, "GET");
        if (path.length == 5) {
            queryFields(query);
            return new Result(200, run(key, runId));
        }
        if (path.length == 6) {
            queryFields(query, "afterWorkItemId", "limit");
            String after = cursor(query, "afterWorkItemId");
            int count = limit(query);
            run(key, runId);
            return new Result(200, scheduler.queryWorkItems(runId, after, count));
        }
        String workItemId = identity(path[6]);
        if (path.length == 7) {
            queryFields(query);
            run(key, runId);
            return new Result(200, work(runId, workItemId));
        }
        queryFields(query, "afterAttemptNumber", "limit");
        int after = queryInteger(query, "afterAttemptNumber", 0);
        if (after < 0) {
            throw new IllegalArgumentException("尝试游标不能为负数");
        }
        int count = limit(query);
        run(key, runId);
        work(runId, workItemId);
        return new Result(200, scheduler.queryAttempts(workItemId, after, count));
    }

    private Result recentRuns(JobKey key, Map<String, String> query) {
        queryFields(query, "order", "state", "acceptedFrom", "acceptedUntil", "cursor", "limit");
        if (!"acceptedAtDesc".equals(query.get("order"))) {
            throw new IllegalArgumentException("不支持的运行排序");
        }
        JobRunState state = query.containsKey("state") ? JobRunState.valueOf(query.get("state")) : null;
        Instant from = optionalInstant(query, "acceptedFrom");
        Instant until = optionalInstant(query, "acceptedUntil");
        ObjectNode scope = mapper.createObjectNode().put("version", 1).put("application", key.application()).put("name", key.name());
        scope.put("state", state == null ? null : state.name());
        scope.put("acceptedFrom", from == null ? null : from.toString());
        scope.put("acceptedUntil", until == null ? null : until.toString());
        Instant beforeTime = null;
        String beforeId = null;
        String cursor = query.get("cursor");
        if (cursor != null) {
            if (cursor.isEmpty() || cursor.length() > 8192) {
                throw new IllegalArgumentException("近期运行游标无效");
            }
            JsonNode token;
            try {
                token = mapper.readTree(utf8(Base64.getUrlDecoder().decode(cursor)));
            } catch (JacksonException failure) {
                throw new IllegalArgumentException("近期运行游标格式不合法", failure);
            }
            if (token == null) {
                throw new IllegalArgumentException("近期运行游标为空");
            }
            fields(token, "scope", "acceptedAt", "runId");
            if (!scope.equals(token.required("scope"))) {
                throw new IllegalArgumentException("游标不属于当前任务或筛选条件");
            }
            beforeTime = Instant.parse(string(token, "acceptedAt"));
            beforeId = identity(string(token, "runId"));
        }
        JobRunQuery request = new JobRunQuery(key, state, from, until, beforeTime, beforeId, limit(query));
        required(scheduler.findJob(key));
        List<JobRun> items = scheduler.queryRecentRuns(request);
        String next = null;
        if (items.size() == request.limit()) {
            JobRun last = items.getLast();
            ObjectNode token = mapper.createObjectNode().put("acceptedAt", last.acceptedAt().toString()).put("runId", last.runId());
            token.set("scope", scope);
            next = Base64.getUrlEncoder().withoutPadding().encodeToString(mapper.writeValueAsBytes(token));
        }
        return new Result(200, new RecentRunPage(items, next));
    }

    private static @Nullable Instant optionalInstant(Map<String, String> query, String name) {
        String value = query.get(name);
        return value == null ? null : Instant.parse(value);
    }

    private record RecentRunPage(List<JobRun> items, @Nullable String nextCursor) {
    }

    private Result governJob(HttpExchange exchange, JobKey key, String resource, Map<String, String> query) throws IOException {
        if (resource.equals("configuration")) {
            method(exchange, "PUT");
            queryFields(query);
            JsonNode body = body(exchange);
            fields(body, "expectedVersion", "requestId", "spec", "operatorId", "reason");
            UpdateJobRequest request = new UpdateJobRequest(key, longNumber(body, "expectedVersion"),
                    identity(string(body, "requestId")), spec(body.required("spec")),
                    identity(string(body, "operatorId")), string(body, "reason"));
            return new Result(200, scheduler.updateJob(request));
        }
        if (resource.equals("configuration-changes")) {
            method(exchange, "GET");
            queryFields(query, "afterVersion", "limit");
            long after = historyCursor(query, "afterVersion");
            int count = limit(query);
            required(scheduler.findJob(key));
            return new Result(200, scheduler.queryJobChanges(key, after, count));
        }
        method(exchange, "GET", "POST");
        if (exchange.getRequestMethod().equals("POST")) {
            queryFields(query);
            JsonNode body = body(exchange);
            fields(body, "expectedVersion", "requestId", "nextState", "operatorId", "reason");
            ChangeJobStateRequest request = new ChangeJobStateRequest(key, longNumber(body, "expectedVersion"),
                    identity(string(body, "requestId")), JobDefinitionState.valueOf(string(body, "nextState")),
                    identity(string(body, "operatorId")), string(body, "reason"));
            return new Result(200, scheduler.changeJobState(request));
        }
        queryFields(query, "afterSequence", "limit");
        long after = historyCursor(query, "afterSequence");
        int count = limit(query);
        required(scheduler.findJob(key));
        return new Result(200, scheduler.queryJobStateChanges(key, after, count));
    }

    private Result cancellations(HttpExchange exchange, JobKey key, String runId, Map<String, String> query) throws IOException {
        method(exchange, "GET", "POST");
        if (exchange.getRequestMethod().equals("POST")) {
            queryFields(query);
            JsonNode body = body(exchange);
            fields(body, "expectedVersion", "requestId", "operatorId", "reason");
            CancelJobRunRequest request = new CancelJobRunRequest(runId, longNumber(body, "expectedVersion"),
                    identity(string(body, "requestId")), identity(string(body, "operatorId")), string(body, "reason"));
            // 归属在受理前核对；Run 的任务归属不可变，版本及重放条件仍由存储原子复核。
            run(key, runId);
            return new Result(202, scheduler.cancelRun(request));
        }
        queryFields(query, "afterSequence", "limit");
        long after = historyCursor(query, "afterSequence");
        int count = limit(query);
        run(key, runId);
        return new Result(200, scheduler.queryRunCancellations(runId, after, count));
    }

    private Result resolutions(HttpExchange exchange, JobKey key, String runId, String workItemId,
                               Map<String, String> query) throws IOException {
        method(exchange, "GET", "POST");
        if (exchange.getRequestMethod().equals("POST")) {
            queryFields(query);
            JsonNode body = body(exchange);
            fields(body, "expectedVersion", "requestId", "action", "reason", "evidence", "operatorId");
            ResolveWorkItemRequest request = new ResolveWorkItemRequest(workItemId, longNumber(body, "expectedVersion"),
                    identity(string(body, "requestId")), WorkItemResolutionAction.valueOf(string(body, "action")),
                    string(body, "reason"), string(body, "evidence"), identity(string(body, "operatorId")));
            // 父子归属不可变；状态、版本、依据和原请求重放仍由 Store 在原子边界裁决。
            run(key, runId);
            work(runId, workItemId);
            return new Result(200, scheduler.resolveWorkItem(request));
        }
        queryFields(query, "afterVersion", "limit");
        long after = historyCursor(query, "afterVersion");
        int count = limit(query);
        run(key, runId);
        work(runId, workItemId);
        return new Result(200, scheduler.queryWorkItemResolutions(workItemId, after, count));
    }

    private Result rerun(HttpExchange exchange, JobKey key, String sourceRunId, Map<String, String> query) throws IOException {
        method(exchange, "POST");
        queryFields(query);
        JsonNode body = body(exchange);
        fields(body, "expectedDefinitionVersion", "sourceShardVersions", "requestId", "operatorId", "reason");
        RerunJobRequest request = new RerunJobRequest(key, sourceRunId, longNumber(body, "expectedDefinitionVersion"),
                sourceShardVersions(body.required("sourceShardVersions")), identity(string(body, "requestId")),
                identity(string(body, "operatorId")), string(body, "reason"));
        // 来源归属不可变；治理/工作版本、安全条件及原请求回放由 Store 原子复核。
        run(key, sourceRunId);
        return new Result(202, scheduler.rerun(request));
    }

    private static Map<Integer, Long> sourceShardVersions(JsonNode node) {
        if (!node.isObject() || node.isEmpty() || node.size() > MAX_SHARD_COUNT) {
            throw new IllegalArgumentException("重跑须明确选择 1 至 1024 个来源片");
        }
        Map<Integer, Long> versions = new HashMap<>();
        for (String key : node.propertyNames()) {
            int index = Integer.parseInt(key);
            if (index < 0 || !Integer.toString(index).equals(key)) {
                throw new IllegalArgumentException("来源片号必须为规范非负十进制整数");
            }
            long version = longNumber(node, key);
            if (version < 1) {
                throw new IllegalArgumentException("来源片版本必须为正整数");
            }
            versions.put(index, version);
        }
        return versions;
    }

    private JobRun run(JobKey key, String runId) {
        JobRun run = required(scheduler.findRun(runId));
        if (!run.jobKey().equals(key)) {
            throw new HttpFailure(404, SchedulerError.NOT_FOUND);
        }
        return run;
    }

    private JobWorkItem work(String runId, String workItemId) {
        JobWorkItem work = required(scheduler.findWorkItem(workItemId));
        if (!work.runId().equals(runId)) {
            throw new HttpFailure(404, SchedulerError.NOT_FOUND);
        }
        return work;
    }

    private JobSpec spec(JsonNode node) {
        fields(node, "handlerKey", "parameters", "executionPolicy", "sharding", "schedule");
        String handler = identity(string(node, "handlerKey"));
        String parameters = string(node, "parameters");
        ExecutionPolicy policy = policy(node.required("executionPolicy"));
        Sharding sharding = sharding(node.required("sharding"));
        JsonNode plan = node.required("schedule");
        JobSchedule schedule = null;
        if (!plan.isNull()) {
            fields(plan, "cron", "zoneId", "misfirePolicy");
            schedule = new JobSchedule(string(plan, "cron"), string(plan, "zoneId"),
                    MisfirePolicy.valueOf(string(plan, "misfirePolicy")));
        }
        return new JobSpec(handler, parameters, policy, sharding, schedule);
    }

    private static ExecutionPolicy policy(JsonNode node) {
        fields(node, "maxAttempts", "recoveryMode", "retryDelay", "attemptTimeout", "runTimeout");
        Duration runTimeout = null;
        String timeout = nullableString(node.required("runTimeout"));
        if (timeout != null) {
            runTimeout = Duration.parse(timeout);
        }
        return new ExecutionPolicy(integer(node, "maxAttempts"), RecoveryMode.valueOf(string(node, "recoveryMode")),
                Duration.parse(string(node, "retryDelay")), Duration.parse(string(node, "attemptTimeout")), runTimeout);
    }

    private static Sharding sharding(JsonNode node) {
        fields(node, "count", "parameters");
        int count = integer(node, "count");
        if (count < 1 || count > MAX_SHARD_COUNT) {
            throw new IllegalArgumentException("HTTP 分片数超出范围");
        }
        JsonNode parameters = node.required("parameters");
        if (!parameters.isObject()) {
            throw new IllegalArgumentException("分片参数必须为对象");
        }
        Map<Integer, String> values = new HashMap<>();
        for (var entry : parameters.properties()) {
            int index = Integer.parseInt(entry.getKey());
            if (!Integer.toString(index).equals(entry.getKey()) || !entry.getValue().isString()) {
                throw new IllegalArgumentException("分片参数编号或内容不合法");
            }
            values.put(index, entry.getValue().stringValue());
        }
        return new Sharding(count, values);
    }

    private JsonNode body(HttpExchange exchange) throws IOException {
        var types = exchange.getRequestHeaders().get("Content-Type");
        if (types == null || types.size() != 1 || !types.getFirst().split(";", 2)[0].trim().equalsIgnoreCase("application/json")) {
            throw new HttpFailure(415, SchedulerError.REQUEST_CONFLICT);
        }
        byte[] bytes = exchange.getRequestBody().readNBytes(MAX_MESSAGE_BYTES + 1);
        if (bytes.length > MAX_MESSAGE_BYTES) {
            throw new HttpFailure(413, SchedulerError.REQUEST_CONFLICT);
        }
        try {
            JsonNode result = mapper.readTree(utf8(bytes));
            if (result == null || !result.isObject()) {
                throw new IllegalArgumentException("JSON 请求必须为对象");
            }
            return result;
        } catch (JacksonException failure) {
            throw new IllegalArgumentException("JSON 请求不合法", failure);
        }
    }

    private static String[] path(HttpExchange exchange) {
        String raw = exchange.getRequestURI().getRawPath();
        if (!raw.startsWith(PREFIX)) {
            throw new HttpFailure(404, SchedulerError.NOT_FOUND);
        }
        String[] parts = raw.substring(PREFIX.length()).split("/", -1);
        if (parts.length < 2 || parts.length > 8) {
            throw new HttpFailure(404, SchedulerError.NOT_FOUND);
        }
        // 先按原始斜线划分资源层级，再逐段严格解码；%2F 只属于当前标识。
        for (int index = 0; index < parts.length; index++) {
            if (parts[index].isEmpty()) {
                throw new HttpFailure(404, SchedulerError.NOT_FOUND);
            }
            parts[index] = decode(parts[index]);
        }
        if (parts.length == 2 && parts[1].equals("workers")) {
            return parts;
        }
        if (!parts[1].equals("jobs")) {
            throw new HttpFailure(404, SchedulerError.NOT_FOUND);
        }
        boolean jobControl = parts.length == 4
                && Set.of("configuration", "configuration-changes", "state-changes").contains(parts[3]);
        boolean runControl = parts.length == 6 && parts[3].equals("runs")
                && Set.of("cancellations", "reruns", "rerun").contains(parts[5]);
        if (jobControl || runControl) {
            return parts;
        }
        boolean runs = parts.length < 4 || parts[3].equals("runs");
        boolean shards = parts.length < 6 || parts[5].equals("shards");
        boolean workDetails = parts.length < 8 || Set.of("attempts", "resolutions").contains(parts[7]);
        if (!runs || !shards || !workDetails) {
            throw new HttpFailure(404, SchedulerError.NOT_FOUND);
        }
        return parts;
    }

    static Map<String, String> query(HttpExchange exchange) {
        String raw = exchange.getRequestURI().getRawQuery();
        if (raw == null || raw.isEmpty()) {
            return Map.of();
        }
        Map<String, String> values = new HashMap<>();
        for (String entry : raw.split("&", -1)) {
            int separator = entry.indexOf('=');
            if (separator <= 0) {
                throw new IllegalArgumentException("查询参数缺少名称或等号");
            }
            String name = decode(entry.substring(0, separator));
            String value = decode(entry.substring(separator + 1));
            if (values.putIfAbsent(name, value) != null) {
                throw new IllegalArgumentException("查询参数不能重复");
            }
        }
        return values;
    }

    static String decode(String raw) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(raw.length());
        for (int index = 0; index < raw.length();) {
            char ch = raw.charAt(index);
            if (ch == '%') {
                if (index + 2 >= raw.length()) {
                    throw new IllegalArgumentException("百分号编码不完整");
                }
                int high = Character.digit(raw.charAt(index + 1), 16);
                int low = Character.digit(raw.charAt(index + 2), 16);
                if (high < 0 || low < 0) {
                    throw new IllegalArgumentException("百分号编码不合法");
                }
                bytes.write((high << 4) | low);
                index += 3;
            } else {
                int codePoint = raw.codePointAt(index);
                if (Character.isSurrogate(ch) && Character.charCount(codePoint) == 1) {
                    throw new IllegalArgumentException("URI 必须是合法 Unicode");
                }
                bytes.writeBytes(new String(Character.toChars(codePoint)).getBytes(StandardCharsets.UTF_8));
                index += Character.charCount(codePoint);
            }
        }
        return utf8(bytes.toByteArray());
    }

    private static String utf8(byte[] bytes) {
        try {
            return StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException failure) {
            throw new IllegalArgumentException("必须使用合法 UTF-8", failure);
        }
    }

    static String identity(String value) {
        return identity(value, 256);
    }

    private static String identity(String value, int maxLength) {
        if (value.isBlank() || value.length() > maxLength) {
            throw new IllegalArgumentException("管理标识为空或超过长度限制");
        }
        for (int index = 0; index < value.length(); index++) {
            char ch = value.charAt(index);
            if (Character.isHighSurrogate(ch)) {
                if (index + 1 >= value.length() || !Character.isLowSurrogate(value.charAt(index + 1))) {
                    throw new IllegalArgumentException("管理标识必须是合法 Unicode");
                }
                index++;
            } else if (Character.isLowSurrogate(ch)) {
                throw new IllegalArgumentException("管理标识必须是合法 Unicode");
            }
        }
        return value;
    }

    private static void fields(JsonNode node, String... allowed) {
        if (!node.isObject() || !Set.copyOf(node.propertyNames()).equals(Set.of(allowed))) {
            throw new IllegalArgumentException("JSON 字段缺失或不支持");
        }
    }

    private static String string(JsonNode node, String field) {
        JsonNode value = node.required(field);
        if (!value.isString()) {
            throw new IllegalArgumentException("JSON 字段必须为字符串");
        }
        return value.stringValue();
    }

    private static @Nullable String nullableString(JsonNode value) {
        if (value.isNull()) {
            return null;
        }
        if (!value.isString()) {
            throw new IllegalArgumentException("JSON 字段必须为字符串或 null");
        }
        return value.stringValue();
    }

    private static int integer(JsonNode node, String name) {
        JsonNode value = node.required(name);
        if (!value.isIntegralNumber() || !value.canConvertToInt()) {
            throw new IllegalArgumentException("JSON 整数超出范围");
        }
        return value.intValue();
    }

    private static long longNumber(JsonNode node, String name) {
        JsonNode value = node.required(name);
        if (!value.isIntegralNumber() || !value.canConvertToLong()) {
            throw new IllegalArgumentException("JSON 长整数超出范围");
        }
        return value.longValue();
    }

    private static long historyCursor(Map<String, String> query, String name) {
        String value = query.get(name);
        long after = value == null ? 0 : Long.parseLong(value);
        if (after < 0) {
            throw new IllegalArgumentException("历史游标不能为负数");
        }
        return after;
    }

    private static void queryFields(Map<String, String> query, String... allowed) {
        if (!Set.of(allowed).containsAll(query.keySet())) {
            throw new IllegalArgumentException("查询参数不支持");
        }
    }

    private static @Nullable String cursor(Map<String, String> query, String name) {
        String value = query.get(name);
        return value == null ? null : identity(value);
    }

    private static int queryInteger(Map<String, String> query, String name, int fallback) {
        String value = query.get(name);
        return value == null ? fallback : Integer.parseInt(value);
    }

    private static int limit(Map<String, String> query) {
        int limit = queryInteger(query, "limit", 50);
        if (limit < 1 || limit > 100) {
            throw new IllegalArgumentException("分页大小超出范围");
        }
        return limit;
    }

    private static void method(HttpExchange exchange, String... allowed) {
        if (!Set.of(allowed).contains(exchange.getRequestMethod())) {
            exchange.getResponseHeaders().set("Allow", String.join(", ", allowed));
            throw new HttpFailure(405, SchedulerError.REQUEST_CONFLICT);
        }
    }

    private static <T> T required(@Nullable T value) {
        if (value == null) {
            throw new HttpFailure(404, SchedulerError.NOT_FOUND);
        }
        return value;
    }

    private static int status(SchedulerError error) {
        return switch (error) {
            case ACCESS_DENIED -> 403;
            case NOT_FOUND -> 404;
            case STATE_CONFLICT, REQUEST_CONFLICT, EXECUTION_EXPIRED -> 409;
            case UNAVAILABLE -> 503;
        };
    }

    private void respondError(HttpExchange exchange, int status, SchedulerError error) throws IOException {
        respond(exchange, status, Map.of("version", 1, "error", error.name()));
    }

    private void respond(HttpExchange exchange, int status, Object response) throws IOException {
        byte[] bytes;
        try (LimitedResponse output = new LimitedResponse()) {
            mapper.writeValue(output, response);
            bytes = output.toByteArray();
        } catch (RuntimeException failure) {
            status = 503;
            bytes = "{\"version\":1,\"error\":\"UNAVAILABLE\"}".getBytes(StandardCharsets.UTF_8);
        }
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private record Result(int status, Object value) {
    }

    private static final class LimitedResponse extends ByteArrayOutputStream {

        @Override
        public synchronized void write(int value) {
            if (count == MAX_MESSAGE_BYTES) {
                throw new IllegalStateException("响应超过预算");
            }
            super.write(value);
        }

        @Override
        public synchronized void write(byte[] values, int offset, int length) {
            if (length > MAX_MESSAGE_BYTES - count) {
                throw new IllegalStateException("响应超过预算");
            }
            super.write(values, offset, length);
        }
    }

    private static final class HttpFailure extends RuntimeException {

        private static final long serialVersionUID = 1L;

        private final int status;

        private final SchedulerError error;

        private HttpFailure(int status, SchedulerError error) {
            this.status = status;
            this.error = error;
        }
    }
}
