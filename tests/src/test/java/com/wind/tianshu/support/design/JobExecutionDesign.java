package com.wind.tianshu.support.design;

import com.wind.tianshu.WindJobHandler;
import com.wind.tianshu.model.JobContext;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.support.design.enums.AttemptState;
import com.wind.tianshu.support.design.enums.RecoveryMode;
import com.wind.tianshu.support.design.enums.RunState;
import com.wind.tianshu.support.design.enums.ShardState;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.function.Function;

/**
 * C05 的候选使用契约集中放在测试作用域，避免把尚未验证的类型发布为 core API。
 * 仅验证执行及恢复切片；计划与治理完整协议不在这个候选中伪装为已实现。
 *
 * @author wuxp
 * @since 2026-10-28
 */
@NullMarked
public final class JobExecutionDesign {

    private JobExecutionDesign() {
    }

    /**
     * 处理器允许的恢复与安全让出上限，由业务声明而非由任务配置推断。
     */
    public record HandlerCapability(String contractId, RecoveryMode maxRecovery, boolean yieldAllowed) {

        public HandlerCapability {
            if (contractId.isBlank()) {
                throw new IllegalArgumentException("处理器契约标识不能为空");
            }
        }

        public boolean supports(RecoveryMode mode) {
            return switch (mode) {
                case NONE -> true;
                case AFTER_FAILURE -> maxRecovery != RecoveryMode.NONE;
                case INCLUDING_UNCONFIRMED -> maxRecovery == RecoveryMode.INCLUDING_UNCONFIRMED;
            };
        }

        public boolean permits(HandlerCapability other) {
            return contractId.equals(other.contractId()) && supports(other.maxRecovery()) && (!other.yieldAllowed() || yieldAllowed);
        }
    }

    /**
     * Worker 的本地绑定将稳定处理器标识、能力声明、解码和业务执行保持在一起。
     */
    public record HandlerBinding<P>(String handlerKey, HandlerCapability capability,
                                    Function<String, P> decoder, WindJobHandler<P> handler) {
    }

    /**
     * 完整且固定的逻辑片配置；片参数不承担处理实例身份。
     */
    public record Sharding(int count, Map<Integer, String> parameters) {

        public Sharding {
            if (count < 1) {
                throw new IllegalArgumentException("逻辑分片数必须为正数");
            }
            parameters = Map.copyOf(parameters);
            for (int index : parameters.keySet()) {
                if (index < 0 || index >= count) {
                    throw new IllegalArgumentException("片参数的编号必须在逻辑分片范围内");
                }
            }
        }
    }

    /**
     * 本执行切片所需的最小配置；Run 中保存应用参数覆盖后的有效快照。
     */
    public record JobSpec(String handlerKey, String parameters, Sharding sharding, RecoveryPolicy recoveryPolicy) {

        public JobSpec(String handlerKey, String parameters, Sharding sharding) {
            this(handlerKey, parameters, sharding, new RecoveryPolicy(RecoveryMode.NONE, 0, Duration.ZERO));
        }
    }

    /**
     * 本轮恢复规则的最小投影；重试预算在决定再次执行时占用，正常让出不占用。
     */
    public record RecoveryPolicy(RecoveryMode mode, int maxRetries, Duration retryDelay) {

        public RecoveryPolicy {
            if (maxRetries < 0 || retryDelay.isNegative()) {
                throw new IllegalArgumentException("重试预算和间隔不能为负数");
            }
        }
    }

    /**
     * 当前配置及其版本；代码绑定与配置更新是不同操作。
     */
    public record JobDefinition(JobKey key, JobSpec spec, long version) {
    }

    /**
     * 受理结果与执行快照，取消意图不等于业务已经停止。
     */
    public record JobRun(String runId, JobKey jobKey, long definitionVersion, JobSpec snapshot, Instant scheduledAt,
                         RunState state, boolean cancelRequested) {
    }

    /**
     * 一轮内的独立分片事实；重试预算与再次可执行时间均由提供者在原子边界维护。
     */
    public record JobShard(String shardId, String runId, int index, int count, @Nullable String shardParameter,
                           ShardState state, @Nullable String currentAttemptId, int retries, Instant availableAt) {
    }

    /**
     * 一次授权与回报的持久事实；started 表示执行入口已被占用，不证明 Handler 已开始。
     */
    public record ExecutionAttempt(String attemptId, String runId, String shardId, String workerId, int number,
                                   AttemptState state, Instant expiresAt, boolean yieldRequested, boolean started,
                                   @Nullable ExecutionOutcome reportedOutcome, boolean retryable, @Nullable String detail) {
    }

    /**
     * 可序列化的领取结果；执行时在本地绑定 WindJobExecution 控制能力。
     */
    public record ExecutionAssignment(JobContext context, String workerId, String handlerKey, String parameters, Instant expiresAt) {
    }

}
