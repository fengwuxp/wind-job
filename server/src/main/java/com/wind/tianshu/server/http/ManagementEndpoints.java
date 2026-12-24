package com.wind.tianshu.server.http;

import com.wind.tianshu.core.definition.WindJobDefinition;
import com.wind.tianshu.core.enums.RerunScope;
import com.wind.tianshu.core.protocol.WindProtocolException;
import com.wind.tianshu.core.protocol.enums.ProtocolErrorCode;
import com.wind.tianshu.server.service.JobGovernanceService;
import io.netty.handler.codec.http.FullHttpRequest;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * 管理资源的 HTTP 适配器。Java 客户端和控制台使用同一组应用路径、版本条件和错误响应。
 */
@NullMarked
final class ManagementEndpoints {

    static final String PREFIX = "/tianshu/api/v1/";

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
     * @param request 管理路径与请求条件
     * @return 资源、回执或空值
     */
    @Nullable Object route(FullHttpRequest exchange, ManagementRequest request) {
        List<String> path = request.path();
        if (!path.getFirst().equals("apps")) {
            throw ManagementRequest.missing();
        }
        if (path.size() == 1) {
            request.requireMethod("GET");
            return jobs.apps();
        }
        if (path.size() < 3) {
            throw ManagementRequest.missing();
        }
        String app = path.get(1);
        String resource = path.get(2);
        if (resource.equals("jobs")) {
            return routeJobs(exchange, request, app);
        }
        if (resource.equals("runs")) {
            return routeRuns(exchange, request, app);
        }
        if (path.size() != 3) {
            throw ManagementRequest.missing();
        }
        request.requireMethod("GET");
        return switch (resource) {
            case "workers" -> jobs.workers(app, request.page(), request.size());
            case "audits" -> jobs.audits(app, request.page(), request.size());
            default -> throw ManagementRequest.missing();
        };
    }

    private @Nullable Object routeJobs(FullHttpRequest exchange, ManagementRequest request, String app) {
        List<String> path = request.path();
        String operator = request.operator();
        if (path.size() == 3) {
            if (request.method().equals("GET")) {
                return jobs.jobs(app, request.page(), request.size());
            }
            request.requireMethod("POST");
            WindJobDefinition definition = json.read(exchange, WindJobDefinition.class);
            return jobs.saveJob(app, definition, request.overwrite(), request.expectedVersion(), operator);
        }
        String code = path.get(3);
        if (path.size() == 4) {
            return switch (request.method()) {
                case "GET" -> jobs.getJob(app, code);
                case "PUT" -> {
                    WindJobDefinition definition = json.read(exchange, WindJobDefinition.class);
                    checkJobCode(code, definition.jobCode());
                    yield jobs.saveJob(app, definition, true, request.expectedVersion(), operator);
                }
                case "DELETE" -> {
                    jobs.deleteJob(app, code, operator);
                    yield null;
                }
                default -> throw new WindProtocolException(ProtocolErrorCode.METHOD_NOT_ALLOWED, "不支持此作业请求方法");
            };
        }
        if (path.size() != 5) {
            throw ManagementRequest.missing();
        }
        request.requireMethod("POST");
        return switch (path.getLast()) {
            case "enable", "disable" -> {
                jobs.setEnabled(app, code, path.getLast().equals("enable"), operator);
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
                yield jobs.triggerJob(app, code, parameters, delay, requestId, operator);
            }
            default -> throw ManagementRequest.missing();
        };
    }

    private @Nullable Object routeRuns(FullHttpRequest exchange, ManagementRequest request, String app) {
        List<String> path = request.path();
        if (path.size() == 3) {
            request.requireMethod("GET");
            return jobs.runs(app, request.query().get("jobCode"), request.runStatus(), request.page(), request.size());
        }
        String runId = path.get(3);
        if (path.size() == 4) {
            request.requireMethod("GET");
            return jobs.getRun(app, runId);
        }
        if (path.get(4).equals("shards")) {
            request.requireMethod("GET");
            return shardDetails(app, runId, request);
        }
        if (path.size() != 5) {
            throw ManagementRequest.missing();
        }
        request.requireMethod("POST");
        return switch (path.getLast()) {
            case "cancel" -> {
                CancelRequest cancel = json.readOptional(exchange, CancelRequest.class);
                jobs.cancelRun(app, runId, cancel == null ? null : cancel.reason(), request.operator());
                yield null;
            }
            case "rerun" -> {
                RerunRequest rerun = json.read(exchange, RerunRequest.class);
                if (rerun.scope() == null) {
                    throw new IllegalArgumentException("请指定重跑分片范围 scope");
                }
                yield jobs.rerun(app, runId, rerun.scope(), rerun.requestId(), request.operator());
            }
            default -> throw ManagementRequest.missing();
        };
    }

    private Object shardDetails(String app, String runId, ManagementRequest request) {
        List<String> path = request.path();
        if (path.size() == 5) {
            return jobs.shards(app, runId, request.page(), request.size());
        }
        if (path.size() < 7 || !path.get(6).equals("attempts")) {
            throw ManagementRequest.missing();
        }
        int index = Integer.parseInt(path.get(5));
        if (index < 0) {
            throw new IllegalArgumentException("分片序号不能为负数");
        }
        if (path.size() == 7) {
            return jobs.attempts(app, runId, index, request.page(), request.size());
        }
        if (path.size() == 9 && path.getLast().equals("logs")) {
            long epoch = Long.parseLong(path.get(7));
            if (epoch < 1) {
                throw new IllegalArgumentException("尝试代次必须为正数");
            }
            return jobs.logs(app, runId, index, epoch);
        }
        throw ManagementRequest.missing();
    }

    private static void checkJobCode(String pathCode, String bodyCode) {
        if (!pathCode.equals(bodyCode)) {
            throw new IllegalArgumentException("路径和请求体中的作业标识不一致");
        }
    }

    /**
     * 手动触发可选请求体；作业身份取自路径段，若请求体携带 {@code jobCode} 则必须与路径一致。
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
}
