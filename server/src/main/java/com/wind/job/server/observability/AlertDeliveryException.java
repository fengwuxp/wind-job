package com.wind.job.server.observability;

import org.jspecify.annotations.NullMarked;

/**
 * 仅携带已脱敏诊断摘要（状态码与 {@code scheme://host[:port]}）的内部告警投递异常，防止底层网络异常消息泄露完整 Webhook 路径或令牌。
 */
@NullMarked
final class AlertDeliveryException extends Exception {

    private final String safeDiagnostic;

    AlertDeliveryException(String safeDiagnostic) {
        super(safeDiagnostic);
        this.safeDiagnostic = safeDiagnostic;
    }

    AlertDeliveryException(String safeDiagnostic, Throwable cause) {
        super(safeDiagnostic, cause);
        this.safeDiagnostic = safeDiagnostic;
    }

    String safeDiagnostic() {
        return safeDiagnostic;
    }
}
