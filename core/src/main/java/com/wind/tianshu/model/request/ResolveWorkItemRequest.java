package com.wind.tianshu.model.request;

import com.wind.tianshu.enums.WorkItemResolutionAction;
import org.jspecify.annotations.NullMarked;

/**
 * 对待核实工作或其旧执行风险的有依据处置；保留原尝试历史，不重置预算，不突破运行停止条件。
 * 正式 UNKNOWN 可追加成功/失败确认；更改最近确认结论须使用新的依据引用和当前工作版本。
 * 后验确认只递增工作版本并留存处置，不改变 UNKNOWN 调度终态或解除旧执行风险。
 *
 * @param workItemId 待核实工作
 * @param expectedVersion 本次判断所依据的工作版本
 * @param requestId 本次处置请求身份，相同请求可幂等重放
 * @param action 明确的处置动作
 * @param reason 处置原因
 * @param evidence 核实或放弃所依据的记录引用，不直接携带敏感正文；更正应定位新记录或新版本，真实性由操作者负责
 * @param operatorId 由可信调用边界确认的操作人，不能据此字段授予权限
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record ResolveWorkItemRequest(String workItemId, long expectedVersion, String requestId, WorkItemResolutionAction action, String reason, String evidence, String operatorId) {
}
