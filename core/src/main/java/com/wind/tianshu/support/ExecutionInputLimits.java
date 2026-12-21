package com.wind.tianshu.support;

import com.wind.tianshu.enums.SchedulerError;
import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * 单片执行输入的资源预算，不限制历史模型反序列化，也不依赖传输编码。
 * 任务身份、处理器契约和本片全部参数合计至多 128 KiB UTF-8；整个领取批次的文本总预算另预留 1 KiB 内部身份。
 *
 * @author wuxp
 * @since 2026-10-30
 */
@NullMarked
public final class ExecutionInputLimits {

    public static final int MAX_INPUT_BYTES = 128 * 1024;

    public static final int MAX_ASSIGNMENT_TEXT_BYTES = MAX_INPUT_BYTES + 1024;

    private ExecutionInputLimits() {
    }

    /** 新配置和首次受理校验每片预算，超限为请求冲突，不截断任何业务输入。 */
    public static void validate(JobKey key, String handlerKey, String parameters, Sharding sharding,
                                @Nullable HandlerCapability capability) {
        int remaining = remainingInput(key, handlerKey, parameters, capability, MAX_INPUT_BYTES);
        if (remaining < 0) {
            throw oversized();
        }
        for (String parameter : sharding.parameters().values()) {
            if (consume(remaining, parameter) < 0) {
                throw oversized();
            }
        }
    }

    /** 领取前复核旧快照及存储生成的身份；false 表示不能发放执行授权。 */
    public static boolean supports(ShardExecutionAssignment assignment) {
        return assignmentTextBytes(assignment) <= MAX_ASSIGNMENT_TEXT_BYTES;
    }

    /** 返回完整授权文本的字节数；单片超限返回预算加一，供原子领取累计批次预算。 */
    public static int assignmentTextBytes(ShardExecutionAssignment assignment) {
        var context = assignment.context();
        int remaining = remainingInput(context.jobKey(), assignment.handlerKey(), assignment.parameters(),
                assignment.handlerCapability(), MAX_INPUT_BYTES);
        remaining = remainingAssignment(remaining, context.shardParameter(), context.runId(), context.shardRunId());
        return MAX_ASSIGNMENT_TEXT_BYTES - Math.max(consume(remaining, context.attemptId()), -1);
    }

    /**
     * 在授权之前按冻结的分片输入和待生成的尝试标识字节数预估占用，超限返回预算加一。
     * 预选不能代替实际发放时对完整授权的复核。
     */
    public static int assignmentTextBytes(JobRun run, JobWorkItem work, @Nullable HandlerCapability capability, int attemptIdBytes) {
        var shard = work.shard();
        if (shard == null || attemptIdBytes < 0) {
            throw new IllegalArgumentException("预估授权大小需要分片和非负的尝试标识字节数");
        }
        int remaining = remainingInput(run.jobKey(), run.handlerKey(), work.parameters(), capability, MAX_INPUT_BYTES);
        remaining = remainingAssignment(remaining, shard.parameter(), run.runId(), work.workItemId());
        if (remaining < attemptIdBytes) {
            return MAX_ASSIGNMENT_TEXT_BYTES + 1;
        }
        return MAX_ASSIGNMENT_TEXT_BYTES - remaining + attemptIdBytes;
    }

    private static int remainingAssignment(int remaining, @Nullable String shardParameter, String runId, String workId) {
        remaining = consume(remaining, shardParameter);
        if (remaining < 0) {
            return -1;
        }
        remaining += MAX_ASSIGNMENT_TEXT_BYTES - MAX_INPUT_BYTES;
        remaining = consume(remaining, runId);
        return consume(remaining, workId);
    }

    private static int remainingInput(JobKey key, String handlerKey, String parameters,
                                      @Nullable HandlerCapability capability, int budget) {
        int remaining = consume(budget, key.application());
        remaining = consume(remaining, key.name());
        remaining = consume(remaining, handlerKey);
        remaining = consume(remaining, parameters);
        if (capability != null) {
            remaining = consume(remaining, capability.contractId());
        }
        return remaining;
    }

    /** 按 UTF-8 计数且用尽即停，不因校验再分配同等大小的字节数组。 */
    private static int consume(int remaining, @Nullable String value) {
        if (remaining < 0 || value == null) {
            return remaining;
        }
        for (int index = 0; index < value.length() && remaining >= 0; index++) {
            char current = value.charAt(index);
            if (current <= 0x7f) {
                remaining--;
            } else if (current <= 0x7ff) {
                remaining -= 2;
            } else if (Character.isHighSurrogate(current) && index + 1 < value.length()
                    && Character.isLowSurrogate(value.charAt(index + 1))) {
                remaining -= 4;
                index++;
            } else {
                // 不完整代理项保守计三字节，任何适配器都不能因此突破预算。
                remaining -= 3;
            }
        }
        return remaining;
    }

    private static SchedulerException oversized() {
        return new SchedulerException(SchedulerError.REQUEST_CONFLICT, "单片执行输入超过资源预算");
    }
}
