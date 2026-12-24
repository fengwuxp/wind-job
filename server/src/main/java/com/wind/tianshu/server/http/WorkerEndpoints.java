package com.wind.tianshu.server.http;

import com.wind.tianshu.core.protocol.WindProtocolException;
import com.wind.tianshu.core.protocol.WorkerCompleteRequest;
import com.wind.tianshu.core.protocol.WorkerHeartbeatRequest;
import com.wind.tianshu.core.protocol.WorkerPollRequest;
import com.wind.tianshu.core.protocol.WorkerPollResponse;
import com.wind.tianshu.core.protocol.WorkerRegisterRequest;
import com.wind.tianshu.core.protocol.enums.ProtocolErrorCode;
import com.wind.tianshu.server.service.Scheduler;
import io.netty.handler.codec.http.FullHttpRequest;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.concurrent.CompletableFuture;

/**
 * Worker 四原语的输入边界。领取返回可取消的原始等待句柄，其余操作同步完成短事务。
 */
@NullMarked
final class WorkerEndpoints {

    static final String PREFIX = "/tianshu/worker/v1/";
    static final String POLL = PREFIX + "poll";

    private final Scheduler scheduler;
    private final HttpJson json;

    WorkerEndpoints(Scheduler scheduler, HttpJson json) {
        this.scheduler = scheduler;
        this.json = json;
    }

    /**
     * 将领取交给本副本的等待队列，客户端断连时传输层可直接取消该请求。
     *
     * @param exchange 已鉴权的领取请求
     * @return 可取消的异步结果
     */
    CompletableFuture<WorkerPollResponse> poll(FullHttpRequest exchange) {
        WorkerPollRequest request = json.read(exchange, WorkerPollRequest.class);
        return scheduler.broker().holdOrClaim(request, scheduler.leases());
    }

    /**
     * 执行无需挂起的 Worker 请求，回报被围栏拒绝时明确区分协议冲突类别。
     *
     * @param exchange 已鉴权请求
     * @param path 原始协议路径
     * @return 注册或心跳结果，回报成功时为空
     */
    @Nullable Object route(FullHttpRequest exchange, String path) {
        return switch (path) {
            case PREFIX + "register" -> scheduler.leases().register(json.read(exchange, WorkerRegisterRequest.class));
            case PREFIX + "heartbeat" -> scheduler.leases().heartbeat(json.read(exchange, WorkerHeartbeatRequest.class));
            case PREFIX + "complete" -> {
                WorkerCompleteRequest request = json.read(exchange, WorkerCompleteRequest.class);
                if (!scheduler.leases().complete(request)) {
                    throw new WindProtocolException(ProtocolErrorCode.LEASE_FENCED, "租约已失效");
                }
                yield null;
            }
            default -> throw new WindProtocolException(ProtocolErrorCode.NOT_FOUND, "Worker 接口不存在");
        };
    }
}
