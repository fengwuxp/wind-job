package com.wind.tianshu.spi.model;

import com.wind.tianshu.model.HandlerCapability;
import org.jspecify.annotations.NullMarked;

import java.util.Map;
import java.util.Set;

/**
 * Worker 的领取请求；已经产生授权时，相同应用、进程和请求身份重放返回原批次。
 * 空领取不建立回执，相同请求后续可以发现新工作。
 *
 * @param application 业务应用范围，由宿主接入边界约束，声明字段不代表已认证身份
 * @param workerId 本次进程启动的唯一身份
 * @param requestId 本次领取请求身份；重试同一请求时保持不变
 * @param handlerKeys 本地能够执行的业务能力集合，不等同于授权
 * @param capacity 当前能够立即承接的工作数量
 * @param handlerCapabilities 本地绑定声明，空映射代表无版本旧请求
 * @param startGated 是否显式使用开始许可协议；旧请求缺省为 false
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record ClaimWorkRequest(String application, String workerId, String requestId, Set<String> handlerKeys, int capacity,
                               Map<String, HandlerCapability> handlerCapabilities, boolean startGated) {

    /**
     * 按本地处理器能力领取需要开始许可的分片。领取成功仅获得 GRANTED 授权，
     * Worker 必须再取得开始许可才能调用业务处理器。旧构造器的默认协议保持不变。
     *
     * @param application 业务应用范围
     * @param workerId 本次启动的 Worker 身份
     * @param requestId 领取请求身份，结果未确认时沿用原值
     * @param handlerCapabilities 当前可执行的处理器及其能力声明
     * @param capacity 当前可立即承接的分片数
     * @return 领取范围与能力声明一致的请求
     * @throws IllegalArgumentException 处理器集合为空或容量非正
     */
    public static ClaimWorkRequest withStartPermit(String application, String workerId, String requestId,
                                                   Map<String, HandlerCapability> handlerCapabilities, int capacity) {
        return new ClaimWorkRequest(application, workerId, requestId, handlerCapabilities, capacity, true);
    }

    public ClaimWorkRequest(String application, String workerId, String requestId, Set<String> handlerKeys, int capacity) {
        this(application, workerId, requestId, handlerKeys, capacity, Map.of(), false);
    }

    public ClaimWorkRequest(String application, String workerId, String requestId, Map<String, HandlerCapability> handlerCapabilities, int capacity) {
        this(application, workerId, requestId, handlerCapabilities.keySet(), capacity, handlerCapabilities, false);
    }

    public ClaimWorkRequest(String application, String workerId, String requestId, Map<String, HandlerCapability> handlerCapabilities, int capacity, boolean startGated) {
        this(application, workerId, requestId, handlerCapabilities.keySet(), capacity, handlerCapabilities, startGated);
    }

    public ClaimWorkRequest(String application, String workerId, String requestId, Set<String> handlerKeys, int capacity, Map<String, HandlerCapability> handlerCapabilities) {
        this(application, workerId, requestId, handlerKeys, capacity, handlerCapabilities, false);
    }

    public ClaimWorkRequest {
        handlerKeys = Set.copyOf(handlerKeys);
        handlerCapabilities = handlerCapabilities == null ? Map.of() : Map.copyOf(handlerCapabilities);
        if (handlerKeys.isEmpty() || capacity < 1) {
            throw new IllegalArgumentException("领取请求必须包含处理能力和正数容量");
        }
        if (!handlerKeys.containsAll(handlerCapabilities.keySet())) {
            throw new IllegalArgumentException("处理器能力必须属于领取范围");
        }
    }
}
