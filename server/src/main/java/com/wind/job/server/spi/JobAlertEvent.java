package com.wind.job.server.spi;

import com.wind.job.core.enums.TriggerType;
import com.wind.job.core.protocol.ProtocolPreconditions;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.UUID;

/**
 * 调度事务提交后发布的异常终态告警事件快照。
 *
 * <p>仅在两类高信号异常终态产生：
 * <ul>
 *   <li>{@link AlertType#RUN_FAILED}：单次任务运行的所有重试与故障转移均已收口，最终运行状态聚合为 {@code FAILED}；</li>
 *   <li>{@link AlertType#ATTEMPT_LOST}：分片尝试因租约到期失联或领取响应未确认被服务端收回，外部执行结果未知，需关注业务幂等核实。</li>
 * </ul>
 *
 * @param eventId      全局唯一告警事件标识（可用于接收端幂等去重）
 * @param type         异常告警类型
 * @param occurredAt   服务端权威裁决时刻
 * @param namespace    所属命名空间（为空时自动归一化为 {@code default}）
 * @param appCode      所属应用编码
 * @param jobCode      所属任务编码
 * @param runId        所属运行唯一标识
 * @param triggerType  本次运行的触发来源
 * @param shardIndex   分片序号，运行级告警为空
 * @param attemptEpoch 分片尝试领取代次，运行级告警为空
 * @param workerId     原租约持有节点标识，运行级告警为空
 * @param traceId      分片尝试关联的日志追踪标识，运行级告警或无追踪记录时为空
 * @param reason       失败或失联原因摘要，可空
 */
@NullMarked
public record JobAlertEvent(String eventId, AlertType type, Instant occurredAt,
                            @Nullable String namespace, String appCode, String jobCode, String runId,
                            TriggerType triggerType, @Nullable Integer shardIndex, @Nullable Long attemptEpoch,
                            @Nullable String workerId, @Nullable String traceId,
                            @Nullable String reason) {

    public static final int MAX_REASON_LENGTH = 2048;

    public JobAlertEvent {
        namespace = ProtocolPreconditions.normalizeNamespace(namespace);
        if (eventId.isBlank() || appCode.isBlank() || jobCode.isBlank() || runId.isBlank()) {
            throw new IllegalArgumentException("告警事件的事件号、应用、任务与运行标识不能为空白");
        }
        if (type == AlertType.ATTEMPT_LOST
                && (shardIndex == null || shardIndex < 0
                || attemptEpoch == null || attemptEpoch < 1
                || workerId == null || workerId.isBlank())) {
            throw new IllegalArgumentException("ATTEMPT_LOST 告警事件必须包含有效的分片序号、尝试代次与节点标识");
        }
        if (reason != null && reason.length() > MAX_REASON_LENGTH) {
            reason = reason.substring(0, MAX_REASON_LENGTH);
        }
    }

    public JobAlertEvent(String eventId, AlertType type, Instant occurredAt,
                         String appCode, String jobCode, String runId, TriggerType triggerType,
                         @Nullable Integer shardIndex, @Nullable Long attemptEpoch,
                         @Nullable String workerId, @Nullable String traceId,
                         @Nullable String reason) {
        this(eventId, type, occurredAt, ProtocolPreconditions.DEFAULT_NAMESPACE, appCode, jobCode, runId,
                triggerType, shardIndex, attemptEpoch, workerId, traceId, reason);
    }

    @Override
    public String namespace() {
        return namespace == null ? ProtocolPreconditions.DEFAULT_NAMESPACE : namespace;
    }

    /**
     * 构造任务运行最终失败（{@link AlertType#RUN_FAILED}）告警事件。
     *
     * @param namespace   所属命名空间
     * @param appCode     所属应用编码
     * @param jobCode     所属任务编码
     * @param runId       运行唯一标识
     * @param triggerType 触发来源
     * @param reason      失败原因摘要
     * @param occurredAt  聚合完成时刻
     * @return 运行终态失败告警事件
     */
    public static JobAlertEvent runFailed(String namespace, String appCode, String jobCode, String runId,
                                          TriggerType triggerType, @Nullable String reason, Instant occurredAt) {
        return new JobAlertEvent(UUID.randomUUID().toString(), AlertType.RUN_FAILED, occurredAt,
                namespace, appCode, jobCode, runId, triggerType, null, null, null, null, reason);
    }

    public static JobAlertEvent runFailed(String appCode, String jobCode, String runId, TriggerType triggerType,
                                          @Nullable String reason, Instant occurredAt) {
        return runFailed(ProtocolPreconditions.DEFAULT_NAMESPACE, appCode, jobCode, runId, triggerType, reason, occurredAt);
    }

    /**
     * 构造分片尝试结果未知失联（{@link AlertType#ATTEMPT_LOST}）告警事件。
     *
     * @param namespace    所属命名空间
     * @param appCode      所属应用编码
     * @param jobCode      所属任务编码
     * @param runId        运行唯一标识
     * @param triggerType  触发来源
     * @param shardIndex   零基分片序号
     * @param attemptEpoch 失联尝试代次
     * @param workerId     原租约持有节点标识
     * @param traceId      尝试追踪标识，可空
     * @param reason       失联原因说明，可空
     * @param occurredAt   回收裁决时刻
     * @return 分片尝试失联告警事件
     */
    public static JobAlertEvent attemptLost(String namespace, String appCode, String jobCode, String runId,
                                            TriggerType triggerType, int shardIndex, long attemptEpoch,
                                            String workerId, @Nullable String traceId, @Nullable String reason,
                                            Instant occurredAt) {
        return new JobAlertEvent(UUID.randomUUID().toString(), AlertType.ATTEMPT_LOST, occurredAt,
                namespace, appCode, jobCode, runId, triggerType, shardIndex, attemptEpoch, workerId, traceId, reason);
    }

    public static JobAlertEvent attemptLost(String appCode, String jobCode, String runId, TriggerType triggerType,
                                            int shardIndex, long attemptEpoch, String workerId,
                                            @Nullable String traceId, @Nullable String reason, Instant occurredAt) {
        return attemptLost(ProtocolPreconditions.DEFAULT_NAMESPACE, appCode, jobCode, runId, triggerType,
                shardIndex, attemptEpoch, workerId, traceId, reason, occurredAt);
    }

    /**
     * 服务端主动告警事件类别。
     */
    public enum AlertType {
        /**
         * 任务运行最终聚合为失败。
         */
        RUN_FAILED,
        /**
         * 分片尝试因租约过期或领取未确认被回收为结果未知（LOST）。
         */
        ATTEMPT_LOST
    }
}
