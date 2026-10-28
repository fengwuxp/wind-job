package com.wind.tianshu.spi.model;

import org.jspecify.annotations.NullMarked;

import java.util.Set;

/**
 * Worker 的领取请求；已经产生授权时，相同应用、进程和请求身份重放返回原批次。
 * 空领取不建立回执，相同请求后续可以发现新工作。
 *
 * @param application 业务应用范围，仍须与认证范围匹配
 * @param workerId 本次进程启动的唯一身份
 * @param requestId 本次领取请求身份；重试同一请求时保持不变
 * @param handlerKeys 本地能够执行的业务能力集合，不等同于授权
 * @param capacity 当前能够立即承接的工作数量
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record ClaimWorkRequest(String application, String workerId, String requestId, Set<String> handlerKeys, int capacity) {

    public ClaimWorkRequest {
        handlerKeys = Set.copyOf(handlerKeys);
        if (handlerKeys.isEmpty() || capacity < 1) {
            throw new IllegalArgumentException("领取请求必须包含处理能力和正数容量");
        }
    }
}
