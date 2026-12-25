package com.wind.job.client;

import ch.qos.logback.classic.spi.ILoggingEvent;
import com.wind.logging.logback.mask.MaskingMessageConverter;
import com.wind.logging.logback.middleware.MiddlewareTagTurboFilter;
import org.jspecify.annotations.NullMarked;

import java.util.function.Function;

/**
 * {@code wind-logging} 可选依赖桥接器。仅在类路径存在 {@code wind-logging} 时调用，
 * 自动完成 {@code wind-job} 中间件日志打标与 {@link MaskingMessageConverter} 敏感参数脱敏。
 */
@NullMarked
final class WindLoggingSupport {

    private WindLoggingSupport() {
    }

    static void registerMiddlewareMapping() {
        MiddlewareTagTurboFilter.mapping("wind-job", "com.wind.job");
    }

    static Function<ILoggingEvent, String> createMaskingFormatter() {
        MaskingMessageConverter converter = new MaskingMessageConverter();
        converter.start();
        return converter::convert;
    }
}
