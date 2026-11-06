package com.wind.tianshu.model.query;

import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.model.JobKey;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;

/**
 * 所选任务按受理时间、运行标识倒序检索；筛选的是调度状态，不是后验业务核实结论。
 * 各页读取当前事实，不承诺跨页快照；游标须来自相同任务和筛选条件。
 *
 * @param jobKey 所属任务
 * @param state 可选调度状态
 * @param acceptedFrom 受理时间下界，包含；null 表示无下界
 * @param acceptedUntil 受理时间上界，不包含；null 表示无上界
 * @param beforeAcceptedAt 上一页末项受理时间，保留完整 Instant 精度；与 beforeRunId 同时提供
 * @param beforeRunId 上一页末项标识，按 Java 字符串全序；游标排他
 * @param limit 页大小，1 至 100
 * @author wuxp
 * @since 2026-11-06
 */
@NullMarked
public record JobRunQuery(JobKey jobKey, @Nullable JobRunState state, @Nullable Instant acceptedFrom,
                          @Nullable Instant acceptedUntil, @Nullable Instant beforeAcceptedAt,
                          @Nullable String beforeRunId, int limit) {

    public JobRunQuery {
        if (limit < 1 || limit > 100) {
            throw new IllegalArgumentException("近期运行页大小必须在 1 至 100 之间");
        }
        if (acceptedFrom != null && acceptedUntil != null && !acceptedFrom.isBefore(acceptedUntil)) {
            throw new IllegalArgumentException("受理时间范围必须为非空左闭右开区间");
        }
        if ((beforeAcceptedAt == null) != (beforeRunId == null)) {
            throw new IllegalArgumentException("近期运行游标必须同时提供时间与标识");
        }
        if (beforeRunId != null && (beforeRunId.isBlank() || beforeRunId.length() > 256)) {
            throw new IllegalArgumentException("运行游标标识为空或超过长度限制");
        }
    }
}
