package com.wind.tianshu.core.client;

import com.wind.tianshu.core.definition.WindJobDefinition;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;

/**
 * 管理端与客户端读取到的作业状态视图。计划游标推进与配置版本分离，乐观锁更新定义时携带读取时的 {@code version}。
 *
 * @param appCode           所属应用编码
 * @param definition        当前生效的作业定义
 * @param version           配置版本号（从 1 起，仅修改定义时递增）
 * @param nextTriggerAt     下一次计划触发时刻，作业停用、纯手动触发或等待前次完成时为空
 * @param bufferedTriggerAt 运行重叠策略为 {@code BUFFER_ONE} 时保留的待补发计划触发时刻，无缓冲时为空
 */
@NullMarked
public record WindJobView(String appCode, WindJobDefinition definition, long version,
                          @Nullable Instant nextTriggerAt, @Nullable Instant bufferedTriggerAt) {
}
