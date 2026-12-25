package com.wind.job.server.http;

import com.wind.job.core.definition.WindJobDefinition;
import com.wind.job.core.enums.RerunScope;
import com.wind.job.core.protocol.ProtocolPreconditions;
import com.wind.job.core.protocol.WindProtocolException;
import com.wind.job.core.protocol.enums.ProtocolErrorCode;
import com.wind.job.server.service.JobGovernanceService;
import io.netty.handler.codec.http.FullHttpRequest;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * 管理资源的 HTTP 适配器。同时支持 {@code /namespaces/{namespace}/apps/{appCode}/...} 显式命名空间路径
 * 与 {@code /apps/{appCode}/...} 默认空间（{@code default}）兼容别名。
 */
@NullMarked
final class ManagementEndpoints {

    static final String PREFIX = "/wind-job/api/v1/";

    private final JobGovernanceService jobs;
    private final HttpJson json;

    ManagementEndpoints(JobGovernanceService jobs, HttpJson json) {
        this.jobs = jobs;
        this.json = json;
    }

    /**
     * 按已解码的路径分派管理操作，命令无返回数据时仍由上层包装成功响应。
     *
     * @param exchange 原始请求，按具体操作读取请求体
     * @param request  管理路径与请求条件
     * @return 资源、回执或空值
     */
    @Nullable Object route(FullHttpRequest exchange, ManagementRequest request) {
        List<String> path = request.path();
        String root = path.getFirst();
        if (root.equals("namespaces")) {
            return routeNamespaces(exchange, request, path);
        }
        if (root.equals("app-summaries")) {
            if (path.size() != 1) {
                throw ManagementRequest.missing();
            }
            request.requireMethod("GET");
            return jobs.appSummaries(ProtocolPreconditions.DEFAULT_NAMESPACE, request.keyword(),
                    request.page(), request.size());
        }
        if (root.equals("apps")) {
            if (path.size() == 1) {
                return routeAppCollection(exchange, request, ProtocolPreconditions.DEFAULT_NAMESPACE);
            }
            String app = path.get(1);
            if (path.size() == 2) {
                return routeSingleApp(exchange, request, ProtocolPreconditions.DEFAULT_NAMESPACE, app);
            }
            return routeAppResource(exchange, request, ProtocolPreconditions.DEFAULT_NAMESPACE, app,
                    path.subList(2, path.size()));
        }
        throw ManagementRequest.missing();
    }

    private @Nullable Object routeNamespaces(FullHttpRequest exchange, ManagementRequest request, List<String> path) {
        if (path.size() == 1) {
            request.requireMethod("GET");
            return jobs.namespaces();
        }
        if (path.size() < 3) {
            throw ManagementRequest.missing();
        }
        String namespace = ProtocolPreconditions.requireNamespace(path.get(1));
        String collection = path.get(2);
        if (collection.equals("app-summaries")) {
            if (path.size() != 3) {
                throw ManagementRequest.missing();
            }
            request.requireMethod("GET");
            return jobs.appSummaries(namespace, request.keyword(), request.page(), request.size());
        }
        if (!collection.equals("apps")) {
            throw ManagementRequest.missing();
        }
        if (path.size() == 3) {
            return routeAppCollection(exchange, request, namespace);
        }
        String app = path.get(3);
        if (path.size() == 4) {
            return routeSingleApp(exchange, request, namespace, app);
        }
        return routeAppResource(exchange, request, namespace, app, path.subList(4, path.size()));
    }

    private Object routeAppCollection(FullHttpRequest exchange, ManagementRequest request, String namespace) {
        if (request.method().equals("GET")) {
            return jobs.apps(namespace);
        }
        if (request.method().equals("POST")) {
            AppPayload payload = json.read(exchange, AppPayload.class);
            if (payload.appCode() == null || payload.appCode().isBlank()) {
                throw new IllegalArgumentException("appCode 不能为空白");
            }
            return jobs.createApp(namespace, payload.appCode(), payload.appName(), payload.owner(),
                    payload.description(), request.overwrite(), request.operator());
        }
        throw new WindProtocolException(ProtocolErrorCode.METHOD_NOT_ALLOWED, "不支持此应用集合请求方法");
    }

    private @Nullable Object routeSingleApp(FullHttpRequest exchange, ManagementRequest request,
                                            String namespace, String app) {
        return switch (request.method()) {
            case "GET" -> jobs.getApp(namespace, app);
            case "PUT" -> {
                AppPayload payload = json.read(exchange, AppPayload.class);
                if (payload.appCode() != null && !app.equals(payload.appCode())) {
                    throw new IllegalArgumentException("路径和请求体中的应用标识不一致");
                }
                yield jobs.updateApp(namespace, app, payload.appName(), payload.owner(),
                        payload.description(), request.operator());
            }
            case "DELETE" -> {
                jobs.deleteApp(namespace, app, request.operator());
                yield null;
            }
            default -> throw new WindProtocolException(ProtocolErrorCode.METHOD_NOT_ALLOWED, "不支持此应用请求方法");
        };
    }

    private @Nullable Object routeAppResource(FullHttpRequest exchange, ManagementRequest request,
                                              String namespace, String app, List<String> subPath) {
        String resource = subPath.getFirst();
        if (resource.equals("jobs")) {
            return routeJobs(exchange, request, namespace, app, subPath);
        }
        if (resource.equals("runs")) {
            return routeRuns(exchange, request, namespace, app, subPath);
        }
        if (subPath.size() != 1) {
            throw ManagementRequest.missing();
        }
        request.requireMethod("GET");
        return switch (resource) {
            case "overview" -> jobs.overview(namespace, app);
            case "workers" -> jobs.workers(namespace, app, request.page(), request.size());
            case "audits" -> jobs.audits(namespace, app, request.page(), request.size());
            default -> throw ManagementRequest.missing();
        };
    }

    private @Nullable Object routeJobs(FullHttpRequest exchange, ManagementRequest request,
                                       String namespace, String app, List<String> subPath) {
        String operator = request.operator();
        if (subPath.size() == 1) {
            if (request.method().equals("GET")) {
                return jobs.jobs(namespace, app, request.keyword(), request.enabledFilter(),
                        request.triggerTypeFilter(), request.page(), request.size());
            }
            request.requireMethod("POST");
            WindJobDefinition definition = json.read(exchange, WindJobDefinition.class);
            return jobs.saveJob(namespace, app, definition, request.overwrite(), request.expectedVersion(), operator);
        }
        String code = subPath.get(1);
        if (subPath.size() == 2) {
            return switch (request.method()) {
                case "GET" -> jobs.getJob(namespace, app, code);
                case "PUT" -> {
                    WindJobDefinition definition = json.read(exchange, WindJobDefinition.class);
                    checkJobCode(code, definition.jobCode());
                    yield jobs.saveJob(namespace, app, definition, true, request.expectedVersion(), operator);
                }
                case "DELETE" -> {
                    jobs.deleteJob(namespace, app, code, operator);
                    yield null;
                }
                default -> throw new WindProtocolException(ProtocolErrorCode.METHOD_NOT_ALLOWED, "不支持此任务请求方法");
            };
        }
        if (subPath.size() != 3) {
            throw ManagementRequest.missing();
        }
        request.requireMethod("POST");
        return switch (subPath.getLast()) {
            case "enable", "disable" -> {
                jobs.setEnabled(namespace, app, code, subPath.getLast().equals("enable"), operator);
                yield null;
            }
            case "trigger" -> {
                TriggerRequest trigger = json.readOptional(exchange, TriggerRequest.class);
                if (trigger != null && trigger.jobCode() != null) {
                    checkJobCode(code, trigger.jobCode());
                }
                Map<String, Object> parameters = trigger == null || trigger.parameters() == null
                        ? Map.of()
                        : trigger.parameters();
                Duration delay = trigger == null ? null : trigger.delay();
                String requestId = trigger == null ? null : trigger.requestId();
                yield jobs.triggerJob(namespace, app, code, parameters, delay, requestId, operator);
            }
            default -> throw ManagementRequest.missing();
        };
    }

    private @Nullable Object routeRuns(FullHttpRequest exchange, ManagementRequest request,
                                       String namespace, String app, List<String> subPath) {
        if (subPath.size() == 1) {
            request.requireMethod("GET");
            return jobs.runs(namespace, app, request.query().get("jobCode"), request.keyword(),
                    request.runStatus(), request.page(), request.size());
        }
        String runId = subPath.get(1);
        if (subPath.size() == 2) {
            request.requireMethod("GET");
            return jobs.getRun(namespace, app, runId);
        }
        if (subPath.get(2).equals("shards")) {
            request.requireMethod("GET");
            return shardDetails(namespace, app, runId, request, subPath);
        }
        if (subPath.size() != 3) {
            throw ManagementRequest.missing();
        }
        request.requireMethod("POST");
        return switch (subPath.getLast()) {
            case "cancel" -> {
                CancelRequest cancel = json.readOptional(exchange, CancelRequest.class);
                jobs.cancelRun(namespace, app, runId, cancel == null ? null : cancel.reason(), request.operator());
                yield null;
            }
            case "rerun" -> {
                RerunRequest rerun = json.read(exchange, RerunRequest.class);
                if (rerun.scope() == null) {
                    throw new IllegalArgumentException("请指定重跑分片范围 scope");
                }
                yield jobs.rerun(namespace, app, runId, rerun.scope(), rerun.requestId(), request.operator());
            }
            default -> throw ManagementRequest.missing();
        };
    }

    private Object shardDetails(String namespace, String app, String runId, ManagementRequest request,
                                List<String> subPath) {
        if (subPath.size() == 3) {
            return jobs.shards(namespace, app, runId, request.page(), request.size());
        }
        if (subPath.size() < 5 || !subPath.get(4).equals("attempts")) {
            throw ManagementRequest.missing();
        }
        int index = Integer.parseInt(subPath.get(3));
        if (index < 0) {
            throw new IllegalArgumentException("分片序号不能为负数");
        }
        if (subPath.size() == 5) {
            return jobs.attempts(namespace, app, runId, index, request.page(), request.size());
        }
        if (subPath.size() == 7 && subPath.getLast().equals("logs")) {
            long epoch = Long.parseLong(subPath.get(5));
            if (epoch < 1) {
                throw new IllegalArgumentException("尝试代次必须为正数");
            }
            return jobs.logs(namespace, app, runId, index, epoch);
        }
        throw ManagementRequest.missing();
    }

    private static void checkJobCode(String pathCode, String bodyCode) {
        if (!pathCode.equals(bodyCode)) {
            throw new IllegalArgumentException("路径和请求体中的任务标识不一致");
        }
    }

    /**
     * 手动触发可选请求体；任务身份取自路径段，若请求体携带 {@code jobCode} 则必须与路径一致。
     */
    private record TriggerRequest(@Nullable String jobCode, @Nullable Map<String, Object> parameters,
                                  @Nullable Duration delay, @Nullable String requestId) {
    }

    /**
     * 取消原因供审计留存，不参与租约判定。
     */
    private record CancelRequest(@Nullable String reason) {
    }

    /**
     * 必须显式指定重跑分片范围，防止缺失字段时意外重新执行已成功分片。
     */
    private record RerunRequest(@Nullable RerunScope scope, @Nullable String requestId) {
    }

    /**
     * 新建或编辑应用治理元数据的请求载荷；路径已包含应用标识时 {@code appCode} 可省略。
     */
    private record AppPayload(@Nullable String appCode, @Nullable String appName,
                              @Nullable String owner, @Nullable String description) {
    }
}
