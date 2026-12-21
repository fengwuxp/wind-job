package com.wind.tianshu.spi;

import com.wind.tianshu.WindJobQueries;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.WorkerStatus;
import com.wind.tianshu.model.request.CancelJobRunRequest;
import com.wind.tianshu.model.request.ChangeJobStateRequest;
import com.wind.tianshu.model.request.RerunJobRequest;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.model.request.UpdateJobRequest;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.List;

/**
 * 正式分片调度的持久化契约，覆盖普通任务和固定分片。每个实例的管理、执行和查询共享一份调度状态。
 * 状态变更在同一原子边界复核持久身份、版本、时间和准入条件，并保存请求及首次结果。
 * Worker 观察不产生授权。失败由 SchedulerException 区分。无需实现旧任意工作或旧后继断言入口。
 *
 * @author wuxp
 * @since 2026-12-21
 */
@NullMarked
public interface ShardedJobStore extends WindJobQueries, JobExecutionStore {

    /** 创建固定分片配置及可选周期计划；定义和初始游标同事务，时间来自存储。
     * 每片输入遵守 ExecutionInputLimits，超限为 REQUEST_CONFLICT；缺少能力且恢复档位为 NONE 时可先保存。 */
    JobDefinition createJob(JobKey key, JobSpec spec, JobDefinitionState initialState);

    /**
     * 原子更新完整配置、重置计划及保存审计/回执。先识别同请求重放，再检查当前版本及退役条件。
     * 同请求不同内容报告 REQUEST_CONFLICT，过期版本报告 STATE_CONFLICT；旧运行快照不改变。
     * 新配置先复核 ExecutionInputLimits，超限不能提交定义、游标或审计。
     * 新计划从本次存储时间之后计算；停用计划或暂停状态不产生待补偿。
     */
    JobDefinition updateJob(UpdateJobRequest request);

    /**
     * 按 application/name 字典全序分页查询到期或待补偿定义，过滤/时间采样在存储端完成。
     * afterKey 为排他游标；即使 nextAt 尚未到，有 pending 的计划也必须可查询。
     */
    List<JobDefinition> queryDueJobs(@Nullable JobKey afterKey, int limit);

    /**
     * 按当前版本推进计划，在同一事务中复核时间、互斥与未知风险，提交游标/补偿和完整 Run/分片。
     * 返回本次新受理运行；无可受理时返回 null，旧定义版本报告 STATE_CONFLICT。
     * 处理能力首次声明前按计划阻挡推进 SKIP/FIRE_ONCE，不创建空能力 Run；声明后按既有漏触发规则恢复。
     * 这是扫描推进操作而非请求回执查询；重试可推进新的时点，去重以任务/版本/计划 Instant 为准。
     */
    @Nullable JobRun acceptScheduledRun(JobKey key, long expectedVersion);

    /**
     * 记录可信应用的稳定处理器声明；相同声明幂等，不同内容冲突。
     * 应用信任边界由宿主的可信内网或可选认证适配承担；声明字段本身不是认证凭据。
     */
    void declareHandler(String application, String handlerKey, HandlerCapability capability);

    /**
     * 按应用和进程身份原子接受新序号观察，时间由存储提供；旧序号忽略，重复不刷新时间。
     * 同序号内容不同为 REQUEST_CONFLICT；新序号阶段回退为 STATE_CONFLICT。
     * 初次观察允许跳过阶段，本方法不修改任务、尝试、租约或未知执行风险。
     */
    void reportWorkerStatus(WorkerStatus status);

    /**
     * 使用当前持久定义受理运行并在同一事务中冻结配置、有效参数和完整分片集合。
     * 首次受理检查定义版本、启停、其它未收尾 Run 及未回收授权；已收尾正式分片的历史未知不阻挡后续周期。
     * 旧任意工作历史的未核实风险仍保持兼容门禁；新规则不自动改写既存 BLOCKED 或旧快照。
     * 无版本定义可在新运行受理时按可信应用声明冻结处理器能力，不改写定义或已受理运行。
     * 正式分片首次受理必须已有兼容能力，否则 STATE_CONFLICT；有效输入须通过 ExecutionInputLimits，否则 REQUEST_CONFLICT。
     * 显式触发的相同身份重放比较原始参数，
     * 不同参数或与旧工作协议共用触发身份均报告冲突；重放不重新检查版本或重新计算计划时间。
     * null 参数表示使用定义默认值。本方法仅承接显式触发；周期推进由 acceptScheduledRun 使用独立去重空间。
     */
    JobRun acceptShardRun(JobKey key, long expectedVersion, String triggerId, Instant scheduledAt, @Nullable String parameters);

    /**
     * 原子重跑已结束的正式运行：先比较完整原请求，再复核当前治理版本、源分片版本、能力、风险与运行互斥。
     * 所选 UNKNOWN 须已有业务核实且旧执行风险解除；不将同轮自动恢复承诺扩展到跨轮。
     * 来源、原片号/总数/参数、首次新 Run、全部所选工作和审计同事务提交；时刻来自存储。
     * 同请求重放返回首次 OPEN 快照，不表示当前状态或业务完成；异内容 REQUEST_CONFLICT，状态或版本 STATE_CONFLICT。
     * @param request 明确的来源选择及治理版本、请求身份与操作者声明
     * @return 首次受理的新运行快照；原 Run、工作和 Attempt 历史保持
     */
    JobRun acceptRerun(RerunJobRequest request);

    /**
     * 定义状态、计划、完整原请求及审计同事务提交。请求身份在任务状态操作内唯一，暂停/恢复/退役共享空间。
     * 先比较原请求并返回首次 after，再复核新请求的版本和状态；异内容为 REQUEST_CONFLICT，旧版本为 STATE_CONFLICT。
     * 相同目标状态不增加定义版本、不改计划；退役仅允许相同状态或原请求重放，不能恢复。
     * 每个新接受请求分配本任务从 1 开始的独立审计序号，无变化操作也记录，重放不增加记录。
     * 序号、实体变化、回执必须处于同一原子边界；操作者声明不是认证凭据。
     */
    JobDefinition changeJobState(ChangeJobStateRequest request);

    /**
     * 取消意图和审计同事务提交；先识别本运行原请求，完整内容相同返回首次 after，异内容冲突。
     * 首次请求总是复核运行版本，包括已取消或终态；版本不一致为 STATE_CONFLICT。
     * 已取消/终态不改取消时间、业务结果或版本，仅保存接受事实；不改分片、尝试或未知历史。
     * 新接受请求获得本运行从 1 开始的独立审计序号，重放不增加记录；序号与运行版本无关。
     */
    JobRun requestCancellation(CancelJobRunRequest request);

    /**
     * 原子保存核实处置及工作变化；先识别相同请求，再检查版本、授权范围和运行控制条件。
     * 重试不能突破预算或停止条件；历史尝试及原处置依据必须保留。
     * 业务结果确认本身不证明旧执行不再产生副作用，不能仅因此清除未核实执行风险。
     * CONFIRM_EXECUTION_SAFE 仅在无活动授权且风险存在时记录全部旧执行不再产生冲突的核实依据，
     * 清除风险但不更改业务状态、运行终态或历史尝试；已结束工作也可核实。
     * 正式 UNKNOWN 分片可追加成功/失败确认：仅递增工作版本、同事务保存处置，保留原调度状态、Run、Attempt及风险标记。
     * 同结论的新请求按当前版本接受；更改最近业务确认结论必须使用不同依据引用，不能将字符串不同视为外部证据已验证。
     * 业务确认与风险解除顺序独立，其他分片尚未结束也不阻止本片核实；终态工作不能因此重新领取。
     *
     * @param request 可信调用边界确认的处置请求
     * @return 实际提交或幂等命中的工作结果
     */
    JobWorkItem resolveWorkItem(ResolveWorkItemRequest request);
}
