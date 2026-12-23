package com.wind.tianshu.protocol;

import org.jspecify.annotations.NullMarked;

/**
 * Worker 协议的 HTTP 路径。请求与响应均为 JSON，方法均为 POST。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public final class WorkerApi {

    /**
     * 长轮询领取分片，请求 {@link PollRequest}，响应 {@link PollResponse}。
     */
    public static final String POLL = "/worker/v1/poll";

    /**
     * 心跳：声明处理器、续租并接收取消，请求 {@link HeartbeatRequest}，响应 {@link HeartbeatResponse}。
     */
    public static final String HEARTBEAT = "/worker/v1/heartbeat";

    /**
     * 回报执行结果，请求 {@link CompleteRequest}；接受返回 204，过期回报返回 409。
     */
    public static final String COMPLETE = "/worker/v1/complete";

    private WorkerApi() {
    }
}
