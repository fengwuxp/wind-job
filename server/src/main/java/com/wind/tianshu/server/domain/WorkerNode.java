package com.wind.tianshu.server.domain;

import org.jspecify.annotations.NullMarked;

import java.time.Instant;
import java.util.Set;

/**
 * 单个进程最后声明的执行能力。在线观察用于规划及均衡，不代替租约鉴别。
 *
 * @param appCode 所属应用编码
 * @param workerId 进程唯一标识
 * @param handlers 该节点已注册的处理器名称集合
 * @param capacity 最大并行分片数
 * @param lastHeartbeatAt 注册或最近心跳的服务端时刻
 */
@NullMarked
public record WorkerNode(String appCode, String workerId, Set<String> handlers, int capacity, Instant lastHeartbeatAt) {

    public WorkerNode {
        validateIdentity(appCode, workerId);
        handlers = Set.copyOf(handlers);
        if (capacity < 1 || handlers.isEmpty()) {
            throw new IllegalArgumentException("节点必须提供处理器与正数容量");
        }
        handlers.forEach(name -> JobKey.validate(name, "handlerName"));
    }

    /**
     * 约束四种请求共享的节点身份。
     *
     * @param appCode 应用标识
     * @param workerId 进程标识
     * @throws IllegalArgumentException 标识空白、应用超过 256 字符或进程超过 512 字符
     */
    public static void validateIdentity(String appCode, String workerId) {
        JobKey.validate(appCode, "appCode");
        if (workerId.isBlank() || workerId.codePointCount(0, workerId.length()) > 512) {
            throw new IllegalArgumentException("workerId 不能为空白或超过 512 字符");
        }
    }
}
