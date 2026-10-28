package com.wind.tianshu.support.design;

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
import java.util.List;
import java.util.Map;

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
     * 业务完成当前逻辑片；共享处理器不得保存本次执行的可变状态。
     */
    @FunctionalInterface
    public interface JobHandler<P> {

        void execute(P parameters, JobExecution execution) throws Exception;
    }

    /**
     * 业务提供取数和批次处理，模板提供循环及批次边界控制。
     */
    public interface DataflowJobHandler<P, T> {

        List<T> fetch(P parameters, JobExecution execution) throws Exception;

        void process(P parameters, List<T> batch, JobExecution execution) throws Exception;
    }

    /**
     * 本地运行时能力，区别于不可变且可传输的 JobContext；不暴露存储或续约协议。
     */
    public interface JobExecution {

        JobContext context();

        boolean isStopRequested();

        default void checkpoint() {
            if (isStopRequested()) {
                throw new JobStoppedException();
            }
        }
    }

    /**
     * 只表示业务明确响应协作检查，不能用普通异常或发送中断替代。
     */
    public static final class JobStoppedException extends RuntimeException {

        private static final long serialVersionUID = 1L;

        public JobStoppedException() {
            super("业务在检查点协作退出");
        }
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
     * 可传输的执行事实，不持有 Supplier、数据库或动态控制状态。
     */
    public record JobContext(JobKey jobKey, String runId, String shardId, int shardIndex, int shardCount,
                             @Nullable String shardParameter, String attemptId, int attemptNumber, Instant scheduledAt) {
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
     * 一次授权与回报的持久事实；业务文本日志不塞入该对象。
     */
    public record ExecutionAttempt(String attemptId, String runId, String shardId, String workerId, int number,
                                   AttemptState state, Instant expiresAt, boolean yieldRequested,
                                   @Nullable ExecutionOutcome reportedOutcome, @Nullable String detail) {
    }

    /**
     * 可序列化的领取结果；执行时在本地绑定 JobExecution 控制能力。
     */
    public record ExecutionAssignment(JobContext context, String workerId, String handlerKey, String parameters, Instant expiresAt) {
    }

    public static <P, T> JobHandler<P> singleBatch(DataflowJobHandler<P, T> handler) {
        return (parameters, execution) -> processBatch(handler, parameters, execution);
    }

    public static <P, T> JobHandler<P> streaming(DataflowJobHandler<P, T> handler) {
        return (parameters, execution) -> {
            while (processBatch(handler, parameters, execution)) {
                // 下一次取数前再次检查，避免持续数据源无法协作退出。
            }
        };
    }

    private static <P, T> boolean processBatch(DataflowJobHandler<P, T> handler, P parameters, JobExecution execution) throws Exception {
        execution.checkpoint();
        List<T> batch = handler.fetch(parameters, execution);
        if (batch.isEmpty()) {
            return false;
        }
        execution.checkpoint();
        handler.process(parameters, batch, execution);
        return true;
    }
}
