package com.wind.tianshu.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.wind.tianshu.server.domain.JobKey;
import com.wind.tianshu.server.domain.Run;
import com.wind.tianshu.server.domain.Shard;
import com.wind.tianshu.server.service.JobService;
import com.wind.tianshu.server.service.RunService;
import com.wind.tianshu.server.store.WorkerRepository;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 管理 API 的 HTTP 入口，路径前缀 {@code /api/v1}。
 * <p>
 * 可信内网使用，默认不鉴权。修改类操作以请求体中的 {@code version} 为条件；手动触发与重跑以 {@code requestId} 去重。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
final class ManagementEndpoints implements HttpHandler {

    static final String PREFIX = "/api/v1/";

    private static final int DEFAULT_RUN_LIMIT = 20;

    private final JobService jobs;

    private final RunService runs;

    private final WorkerRepository workers;

    private final HttpJson json;

    ManagementEndpoints(JobService jobs, RunService runs, WorkerRepository workers, HttpJson json) {
        this.jobs = jobs;
        this.runs = runs;
        this.workers = workers;
        this.json = json;
    }

    @Override
    public void handle(HttpExchange exchange) {
        json.handle(exchange, () -> route(exchange));
    }

    private void route(HttpExchange exchange) throws Exception {
        String method = exchange.getRequestMethod();
        String[] path = exchange.getRequestURI().getPath().substring(PREFIX.length()).split("/");
        if (path.length >= 3 && path[0].equals("apps") && path[2].equals("jobs")) {
            routeJobs(exchange, method, path);
        } else if (path.length == 3 && path[0].equals("apps") && path[2].equals("workers") && method.equals("GET")) {
            json.write(exchange, 200, workers.list(JobKey.requireIdentifier(path[1], "app")));
        } else if (path.length >= 2 && path[0].equals("runs")) {
            routeRuns(exchange, method, path);
        } else {
            json.empty(exchange, 404);
        }
    }

    private void routeJobs(HttpExchange exchange, String method, String[] path) throws Exception {
        String app = path[1];
        if (path.length == 3) {
            switch (method) {
                case "GET" -> json.write(exchange, 200, jobs.list(app));
                case "POST" -> {
                    JobRequest request = json.read(exchange, JobRequest.class);
                    boolean enabled = request.enabled() == null || request.enabled();
                    json.write(exchange, 201, jobs.create(new JobKey(app, request.requireName()), request.toConfig(),
                            enabled));
                }
                default -> json.empty(exchange, 405);
            }
            return;
        }
        JobKey key = new JobKey(app, path[3]);
        String action = path.length == 5 ? path[4] : "";
        switch (method + " " + action) {
            case "GET " -> json.write(exchange, 200, jobs.find(key));
            case "PUT " -> {
                JobRequest request = json.read(exchange, JobRequest.class);
                json.write(exchange, 200, jobs.update(key, request.toConfig(), request.requireVersion()));
            }
            case "DELETE " -> {
                jobs.delete(key, requireLong(query(exchange), "version"));
                json.empty(exchange, 204);
            }
            case "POST enable" -> json.write(exchange, 200,
                    jobs.enable(key, json.read(exchange, VersionRequest.class).version()));
            case "POST disable" -> json.write(exchange, 200,
                    jobs.disable(key, json.read(exchange, VersionRequest.class).version()));
            case "POST trigger" -> {
                TriggerRequest request = json.read(exchange, TriggerRequest.class);
                json.write(exchange, 200, jobs.trigger(key, request.requestId(), request.jobParameter()));
            }
            case "GET runs" -> {
                String limit = query(exchange).get("limit");
                json.write(exchange, 200, runs.listByJob(key, limit == null ? DEFAULT_RUN_LIMIT : parseInt(limit)));
            }
            default -> json.empty(exchange, 404);
        }
    }

    private void routeRuns(HttpExchange exchange, String method, String[] path) throws IOException {
        String runId = path[1];
        if (path.length == 2 && method.equals("GET")) {
            json.write(exchange, 200, new RunDetail(runs.find(runId), runs.shards(runId)));
        } else if (path.length == 3 && path[2].equals("cancel") && method.equals("POST")) {
            json.write(exchange, 200, runs.cancel(runId));
        } else if (path.length == 3 && path[2].equals("rerun") && method.equals("POST")) {
            RerunRequest request = json.read(exchange, RerunRequest.class);
            json.write(exchange, 200, runs.rerun(runId, request.scope(), request.requestId()));
        } else if (path.length == 5 && path[2].equals("shards") && path[4].equals("attempts") && method.equals("GET")) {
            json.write(exchange, 200, runs.attempts(runId, parseInt(path[3])));
        } else {
            json.empty(exchange, 404);
        }
    }

    private static Map<String, String> query(HttpExchange exchange) {
        String raw = exchange.getRequestURI().getRawQuery();
        Map<String, String> params = new HashMap<>();
        if (raw == null) {
            return params;
        }
        for (String pair : raw.split("&")) {
            int eq = pair.indexOf('=');
            if (eq > 0) {
                params.put(URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8),
                        URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8));
            }
        }
        return params;
    }

    private static long requireLong(Map<String, String> params, String name) {
        String value = params.get(name);
        if (value == null) {
            throw new IllegalArgumentException(name + " 不能为空");
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " 必须是整数：" + value, e);
        }
    }

    private static int parseInt(String value) {
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("必须是整数：" + value, e);
        }
    }

    record VersionRequest(long version) {
    }

    record TriggerRequest(String requestId, @Nullable String jobParameter) {
    }

    record RerunRequest(RunService.RerunScope scope, String requestId) {
    }

    record RunDetail(Run run, List<Shard> shards) {
    }
}
