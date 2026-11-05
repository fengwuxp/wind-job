package com.wind.tianshu.model;

import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import org.jspecify.annotations.NullMarked;

import java.time.Instant;

/**
 * 与工作变化同事务保存的人工处置事实，不替代原执行尝试或当前工作视图。
 * 业务结果核实与旧执行风险核实由请求动作区分；操作人字段本身不构成认证。
 * 正式 UNKNOWN 的后验业务结论来自 request.action，result.state 仍保留原 UNKNOWN。
 * 按结果版本取最近的成功/失败确认可得当前核实结论，不能用最后一条风险解除记录覆盖它。
 *
 * @param request 已接受的处置请求，包含动作、原因、依据引用和操作人
 * @param result 处置提交时的工作快照，不等同后验业务结论；后续变化及请求重放不改写，其版本用于历史分页
 * @param resolvedAt 存储侧记录的首次处置时间，重放不刷新
 * @author wuxp
 * @since 2026-11-01
 */
@NullMarked
public record WorkItemResolution(ResolveWorkItemRequest request, JobWorkItem result, Instant resolvedAt) {
}
