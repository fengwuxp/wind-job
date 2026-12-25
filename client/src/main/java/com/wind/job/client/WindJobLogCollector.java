package com.wind.job.client;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.function.Consumer;

/**
 * Worker 侧分片尝试增量日志采集器可拔插扩展点（SPI）。
 *
 * <p>设计边界：
 * <ul>
 *   <li>{@link #autoDetect()} 为默认策略：当宿主类路径存在 Logback 时自动挂载非阻塞根采集器；若同时存在 {@code wind-logging}，自动登记 {@code wind-job -> com.wind.job} 中间件分类并通过 {@code MaskingMessageConverter} 对日志参数脱敏后再上报；</li>
 *   <li>{@link #noop()} 彻底关闭远程尝试日志采集（业务本地落盘或 Kafka 日志不受任何影响），适用于极端高吞吐或合规禁止日志出域的场景；</li>
 *   <li>使用 Log4j2 或自定义日志后端的应用可实现本接口或注册同名 Spring Bean 无缝替换。</li>
 * </ul>
 */
@NullMarked
@FunctionalInterface
public interface WindJobLogCollector {

    /**
     * 将采集器挂载至宿主日志框架，并在发生日志事件时向 {@code lineSink} 推送单行文本。
     *
     * <p>{@code lineSink} 内部仅在当前线程正处于分片尝试执行域时写入有界缓冲，非任务执行线程调用无副作用。
     *
     * @param lineSink 当前线程分片日志行接收回调
     * @return Worker 停机时用于卸载采集器的句柄，无需卸载或禁用采集时返回 {@code null}
     */
    @Nullable AutoCloseable attach(Consumer<String> lineSink);

    /**
     * 返回不挂载任何日志监听器的空实现。
     *
     * @return 禁用远程日志采集的实现
     */
    static WindJobLogCollector noop() {
        return lineSink -> null;
    }

    /**
     * 自动探测宿主日志环境（优先启用支持 {@code wind-logging} 脱敏的 Logback 采集器，缺失时静默降级）。
     *
     * @return 自适应日志采集器
     */
    static WindJobLogCollector autoDetect() {
        return TraceLogInterceptor::attachDefaultLogback;
    }
}
