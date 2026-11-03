package com.wind.tianshu.model;

import com.wind.tianshu.enums.WorkerPhase;
import org.jspecify.annotations.NullMarked;

import java.util.Map;
import java.util.Objects;

/**
 * Worker 在同一时刻生成的完整观察快照；重试同一快照时保持序号和内容。
 *
 * @param application 声明的应用范围，不构成身份认证
 * @param workerId 本次运行时身份；传输适配可规范化为应用范围归属键
 * @param sequence 本进程单调递增的正数序号
 * @param phase 本地生命周期阶段，不代表在线或健康
 * @param capacity 本地业务容量
 * @param occupiedCapacity 已预留或占用的业务容量，包含等待结果回报的工作
 * @param handlerCapabilities 本地绑定快照，不替代任务配置或领取时的能力复核
 * @author wuxp
 * @since 2026-10-30
 */
@NullMarked
public record WorkerStatus(String application, String workerId, long sequence, WorkerPhase phase, int capacity,
                           int occupiedCapacity, Map<String, HandlerCapability> handlerCapabilities) {

    public WorkerStatus {
        Objects.requireNonNull(phase, "实例阶段不能为空");
        handlerCapabilities = Map.copyOf(handlerCapabilities);
        if (application.isBlank() || workerId.isBlank() || sequence < 1 || capacity < 1) {
            throw new IllegalArgumentException("实例范围、序号或容量不合法");
        }
        if (occupiedCapacity < 0 || occupiedCapacity > capacity) {
            throw new IllegalArgumentException("实例占用超出容量");
        }
        if ((phase == WorkerPhase.STARTING || phase == WorkerPhase.STOPPED) && occupiedCapacity != 0) {
            throw new IllegalArgumentException("启动或停止阶段不能声明业务占用");
        }
        if (handlerCapabilities.keySet().stream().anyMatch(String::isBlank)) {
            throw new IllegalArgumentException("处理器标识不能为空");
        }
    }
}
