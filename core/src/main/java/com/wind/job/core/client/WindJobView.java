package com.wind.job.core.client;

import com.wind.job.core.definition.WindJobDefinition;
import com.wind.job.core.protocol.ProtocolPreconditions;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;

/**
 * 管理端与 {@link WindJobClient} 读取到的任务配置与计划游标状态只读视图。
 *
 * <p>配置版本（{@code version}）与运行期计划游标（{@code nextTriggerAt} / {@code bufferedTriggerAt}）正交分离：
 * 后台触发推进计划时间不会递增 {@code version}；仅人工或代码修改 {@link WindJobDefinition} 时递增 {@code version}，供管理端乐观锁防并发覆盖。
 *
 * @param namespace         所属逻辑环境命名空间
 * @param appCode           所属应用编码
 * @param definition        当前生效的不可变任务定义
 * @param version           配置乐观锁版本号（从 1 起，仅定义变更时递增）
 * @param nextTriggerAt     下一次自动计划触发时刻；任务停用、纯手动触发或 {@code FIXED_DELAY} 在途等待完成时为 {@code null}
 * @param bufferedTriggerAt 重叠策略为 {@code BUFFER_ONE} 时暂存的最近一次待补发计划时刻，无缓冲时为 {@code null}
 */
@NullMarked
public record WindJobView(String namespace, String appCode, WindJobDefinition definition, long version,
                          @Nullable Instant nextTriggerAt, @Nullable Instant bufferedTriggerAt) {

    public WindJobView {
        namespace = ProtocolPreconditions.normalizeNamespace(namespace);
    }
}
