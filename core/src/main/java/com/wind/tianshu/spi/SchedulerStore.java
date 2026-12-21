package com.wind.tianshu.spi;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobRunRerun;
import com.wind.tianshu.model.query.JobRunQuery;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.WorkItemResolution;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.WorkerStatus;
import com.wind.tianshu.model.WorkerObservation;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.JobConfigurationChange;
import com.wind.tianshu.model.JobStateChange;
import com.wind.tianshu.model.JobRunCancellation;
import com.wind.tianshu.model.request.ChangeJobStateRequest;
import com.wind.tianshu.model.request.CancelJobRunRequest;
import com.wind.tianshu.model.request.UpdateJobRequest;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.model.request.RerunJobRequest;
import com.wind.tianshu.spi.model.AcceptJobRunRequest;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ExecutionAssignment;
import com.wind.tianshu.spi.model.LeaseRenewal;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * 持久化执行事实的原子能力。调用方提交事实或意图，适配器在事务内读取当前事实并应用核心规则决定后继。
 * 适配器兑现状态、版本、授权及事务条件；运行策略来自已受理的冻结快照。
 * 所有到期判断使用存储侧一致时间；瞬时错误使用 SchedulerException，不能伪装成条件不满足。
 * 存储不包含业务执行代码，不跨 Handler 调用持有事务；请求去重须保留内容与原结果。
 * 带后继状态参数的三项方法仅为旧调用方保留；新调用使用 reportAttempt 及不带版本/后继参数的回收、停止入口。
 * 兼容入口在首次推进时必须核对版本和后继。缺失或错误的后继断言在版本与执行条件满足时报告 STATE_CONFLICT。
 * 不能先查版本再转调，也不能忽略旧参数。实际消费者迁移确认后再评估移除。
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public interface SchedulerStore {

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

    /** 按应用内任务名升序分页，排他游标；不返回其它应用，无数据为空，不可用抛错。 */
    List<JobDefinition> queryJobs(String application, @Nullable String afterName, int limit);

    /** 查询 updateJob 的已接受变更，按修改后版本升序，不包含旧启停接口的操作者审计。 */
    List<JobConfigurationChange> queryJobChanges(JobKey key, long afterVersion, int limit);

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
     * 按 workerId 升序分页读取指定应用的实例观察，每页包含一致的存储时间样本。
     * afterWorkerId 为排他游标，null 表示第一页；limit 必须为正数。
     * 返回空列表只表示无记录，存储不可用须抛错；不清理失联或停止历史。
     */
    List<WorkerObservation> queryWorkers(String application, @Nullable String afterWorkerId, int limit);

    /**
     * 旧任意工作协议的创建入口，分片配置为 null，工作范围由 {@link #acceptRun} 显式给出。
     * 普通任务应通过 WindJobScheduler 创建单片定义，不能把旧定义推断为单片。
     * 相同身份和相同内容重复创建返回已有定义，已有内容不同则报告冲突，不能覆盖。
     *
     * @param key 应用内稳定任务身份
     * @param handlerKey 业务处理能力名称，由 Worker 本地绑定
     * @param parameters 编码后的任务级输入
     * @param executionPolicy 明确的执行与恢复规则
     * @param initialState ENABLED 或 PAUSED，不接受直接创建退役定义
     * @return 已持久化的定义，新建时版本为 1
     */
    JobDefinition createJob(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy, JobDefinitionState initialState);

    /**
     * 创建无周期计划的固定分片定义，分片配置必填。委托完整配置入口执行校验和原子创建，
     * 相同内容重放返回原定义，不同内容报告冲突，不转换旧任意工作定义。
     */
    default JobDefinition createJob(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy,
                                    JobDefinitionState initialState, Sharding sharding) {
        return createJob(key, new JobSpec(handlerKey, parameters, executionPolicy, sharding, null), initialState);
    }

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

    /** 查询指定新运行的首次重跑受理事实；普通运行或不存在为 null，不可用抛错，须遵守存储生命周期。 */
    @Nullable JobRunRerun findRunRerun(String runId);

    /**
     * 只领取固定分片工作，不得将旧任意工作映射为分片。领取和旧协议共享请求身份作用域；
     * 已发授权的同请求仅在整个批次授权和绑定仍有效且同任务无其它未收尾运行/授权时重放原批次及原到期时间；
     * 任一失效则整个批次报告 EXECUTION_EXPIRED，发现其它未收尾运行/授权或旧任意工作风险则报告状态冲突；
     * 跨协议复用同一身份须拒绝。
     * 同一批的 storeTime 使用本次事务中的同一次存储时间样本；重放不延长授权，但必须重新采样。
     * 确认未开始的授权归还或过期后，若工作回到 READY，按本次存储时间重新排队，仍可立即领取。
     * 新领取优先考虑更早就绪的匹配工作；并发预选与锁后复核不保证严格的全局先后顺序。
     * 空领取不保存回执，可再次轮询；授权仍受租约与运行期限约束。
     * 授权前使用 ExecutionInputLimits 复核完整输入及整个批次文本预算；容量是上限，大输入可少领取。
     * 单片合规但本批字节预算不足时留给下一次领取，不改写原请求容量；历史超限工作原子记录未发权的 REJECTED，
     * 没有旧未知则 FAILED，否则 UNKNOWN，继续筛选其它工作；重复扫描不能重复记录拒绝。
     * 旧已发授权重放若超出当前预算则 STATE_CONFLICT，不缩减批次，等待原授权按原规则回收。
     */
    List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request, Duration leaseDuration);

    /**
     * 原子发放开始许可，仅限新协议 GRANTED 授权；许可不是业务开始事实。
     */
    LeaseRenewal startAttempt(String attemptId, String workerId, String startRequestId);

    /**
     * 原子确认新协议授权尚未发放开始许可并释放；同请求幂等，旧授权不可释放。
     */
    void releaseNotStarted(String attemptId, String workerId, String releaseRequestId, String reason);

    /**
     * 原子改变定义启停状态及版本，须与新运行受理协调。
     * ENABLED 与 PAUSED 可以互转，两者均可退役；RETIRED 不得恢复，操作不修改已有运行。
     *
     * @param jobKey 任务身份
     * @param expectedVersion 调用方依据的定义版本
     * @param nextState 目标状态
     * @return 提交后的定义，版本或迁移不成立时报告冲突
     */
    JobDefinition changeJobState(JobKey jobKey, long expectedVersion, JobDefinitionState nextState);

    /**
     * 定义状态、计划、完整原请求及审计同事务提交。请求身份在任务状态操作内唯一，暂停/恢复/退役共享空间。
     * 先比较原请求并返回首次 after，再复核新请求的版本和状态；异内容为 REQUEST_CONFLICT，旧版本为 STATE_CONFLICT。
     * 相同目标状态不增加定义版本、不改计划；退役仅允许相同状态或原请求重放，不能恢复。
     * 每个新接受请求分配本任务从 1 开始的独立审计序号，无变化操作也记录，重放不增加记录。
     * 序号、实体变化、回执必须处于同一原子边界；操作者声明不是认证凭据。
     */
    JobDefinition changeJobState(ChangeJobStateRequest request);

    /**
     * 按本任务状态操作的独立 sequence 升序查询，afterSequence 排他、首屏 0，limit 为正。
     * 不使用 after.version 作分页游标，不包含旧无请求身份入口的操作；无记录为空，不可用抛错。
     */
    List<JobStateChange> queryJobStateChanges(JobKey key, long afterSequence, int limit);

    /**
     * 原子受理运行及完整工作集合。先按任务和 triggerId 查重，已受理时返回原运行。
     * 去重不能因重新加载了定义或重新计算工作输入而否认此前受理；入口负责稳定绑定原始触发身份。
     * 首次受理核对当前定义版本、启停及适用并发条件，并原子检查此前运行的未核实执行风险，
     * 包括尚未被扫描为过期的失效授权；运行结束、确认业务结果或旧策略允许未知恢复均不能代替风险核实。
     * 在新旧处理器的跨运行安全能力尚无法核实前，任何未解除的旧执行风险都会阻止新运行。
     * 默认同一任务仅允许一个 OPEN 运行，不受 replaySafe 策略影响。
     * 本入口保留旧任意工作受理语义；正式固定分片周期计划使用 acceptScheduledRun，不转换旧工作数据。
     * 当前命令只接受已经完整确定的工作集合，不代表动态生成协议。
     *
     * @param request 冻结定义及完整工作输入
     * @return 实际已持久化运行，可能是去重命中的原运行
     */
    JobRun acceptRun(AcceptJobRunRequest request);

    /**
     * 旧任意工作协议的领取入口。原子保存领取请求及授权批次，筛选可领取工作、创建尝试、递增代次须一起提交。
     * 固定分片使用 {@link #claimShards}，两种协议不能用同一请求身份相互重放。
     * 必须复核运行未停止、工作可领取、剩余预算和同一任务的其他运行是否存在未核实执行，不能仅依赖先前查询。
     * 当前无法核实新旧处理器的跨运行安全能力时，对其他运行的未解除风险保守阻断；不限制同一运行内的安全恢复。
     * 已授予工作的相同请求仅在批次内所有授权仍有效、仍属当前工作且其他运行无未知执行风险时返回原授权，重放不延长租约；
     * 任一授权已失效时整个批次报告 EXECUTION_EXPIRED，不返回缩减批次或发新授权。
     * 空领取不保存回执，允许后续轮询发现新工作。
     *
     * @param request 领取范围和幂等请求
     * @param leaseDuration 调度运行时选定的正数租约时长
     * @return 已提交的不可变授权批次
     */
    List<ExecutionAssignment> claim(ClaimWorkRequest request, Duration leaseDuration);

    /**
     * 条件续租当前执行授权，到期点不能晚于本次尝试的固定截止时间。
     * 已过期、代次不符或执行者不符应返回明确错误；与回收竞争须以提交时事实裁决。
     * 返回的 storeTime 是此次续租事务中检查授权及计算到期点使用的存储时间。
     *
     * @param attemptId 当前尝试身份，工作归属及代次从持久记录定位
     * @param workerId 获授权的 Worker 进程身份
     * @param leaseDuration 调度运行时选定的正数租约时长
     * @return 续租事实及适用停止请求
     */
    LeaseRenewal renew(String attemptId, String workerId, Duration leaseDuration);

    /**
     * 原子确认执行事实并根据冻结策略及当前事实决定工作后继。相同回报重放返回原结果，分类变化须冲突。
     * 同一原子操作的授权、状态与重试校验共用一次存储时间样本。
     * 首次回报须持有有效授权；不可重试的失败不能自动重试。异常或停止不代表外部副作用已回滚。
     * 安全让出后立即可领，不占用失败预算。普通重试按运行快照中的 retryDelay 等待。
     *
     * @param request 执行事实，失败是否可重试由执行者明确报告
     */
    void reportAttempt(ReportExecutionRequest request);

    /**
     * 过渡入口：原子确认结果并推进工作。先返回已接受的重复回报，再检查本次条件；冲突结果不可覆盖。
     * 首次提交的 nextState 必须与提供者决策一致；不再允许调用方自行选择后继。
     * 首次确认须同时核对有效授权、运行和工作版本；READY 后继仅在未停止且预算、期限允许时成立。
     * FAILED/CANCELLED 后继不能隐藏任何相关未核实执行，未知须保留风险；正式分片不再继续本轮时以 UNKNOWN 收尾，旧任意工作仍按原规则 BLOCKED；不得改写历史尝试。
     * READY 的可领取时间由提交边界计算，安全让出和普通重试遵循 {@link #reportAttempt} 的规则。
     *
     * @param request 回报事实
     * @param expectedRunVersion 本次策略判断依据的运行版本
     * @param expectedWorkVersion 本次策略判断依据的工作版本
     * @param nextState 旧调用方声明的后继断言，不能覆盖提供者根据当前事实计算的结果
     * @return 提交或相同回报重放成功为 true；首次提交版本前提变化为 false，不写入回报或状态
     * @deprecated 新调用使用 {@link #reportAttempt(ReportExecutionRequest)}，由提供者在原子边界读取并裁决。
     * 旧调用如需版本前提仍使用本方法；相同回报重放先于版本、授权和后继断言检查，不能用忽略参数的转调替代。
     */
    @Deprecated(since = "1.0.0", forRemoval = false)
    boolean completeAttempt(ReportExecutionRequest request, long expectedRunVersion, long expectedWorkVersion,
                            JobWorkItemState nextState);

    /**
     * 原子回收过期的当前尝试，依据持久事实及冻结策略决定后继；未到期或非当前授权时返回 false。
     * 开始许可前的 GRANTED 到期记为 REJECTED，不占失败预算，若回到 READY 则立即可领。
     * ACTIVE 到期记为 EXPIRED，允许自动恢复时遵守 retryDelay，否则正式分片进入 UNKNOWN、旧任意工作进入 BLOCKED。
     * 未确认执行始终保留风险，重复扫描不改变结果或延迟时间。
     *
     * @param attemptId 被回收的尝试身份
     * @param workerId 原获授权的进程身份
     * @return 本次回收成功为 true，条件不成立为 false
     */
    boolean expireAttempt(String attemptId, String workerId);

    /**
     * 过渡入口：首次提交时所给后继必须等于提供者根据当前事实计算的结果。
     * 提交时重新检查当前到期条件，避免覆盖并发续租。尝试历史、预算及可领取时间同
     * {@link #expireAttempt(String, String)}，回收不会清除更早的未核实执行风险。
     *
     * @param attemptId 被回收的尝试身份
     * @param workerId 原获授权的进程身份
     * @param expectedRunVersion 恢复决策依据的运行版本
     * @param expectedWorkVersion 恢复决策依据的工作版本
     * @param nextState 必须与核心规则依据当前事实计算的后继一致
     * @return 回收成功为 true，当前授权或版本条件已变化为 false
     * @deprecated 新调用使用 {@link #expireAttempt(String, String)}，无需先读版本或预判后继。
     * 本方法继续在同一原子边界复核旧版本条件及后继断言，不得在事务外模拟这些条件。
     */
    @Deprecated(since = "1.0.0", forRemoval = false)
    boolean expireAttempt(String attemptId, String workerId, long expectedRunVersion, long expectedWorkVersion,
                          JobWorkItemState nextState);

    /**
     * 持久化取消意图并阻止后续领取和重试，不把在途或未知工作直接改成取消。
     * 重复取消和终态运行返回原事实，后续扫描须能补齐每个工作项的停止处理。
     *
     * @param runId 指定运行
     * @return 最新持久运行视图
     */
    JobRun requestCancellation(String runId);

    /**
     * 取消意图和审计同事务提交；先识别本运行原请求，完整内容相同返回首次 after，异内容冲突。
     * 首次请求总是复核运行版本，包括已取消或终态；版本不一致为 STATE_CONFLICT。
     * 已取消/终态不改取消时间、业务结果或版本，仅保存接受事实；不改分片、尝试或未知历史。
     * 新接受请求获得本运行从 1 开始的独立审计序号，重放不增加记录；序号与运行版本无关。
     */
    JobRun requestCancellation(CancelJobRunRequest request);

    /**
     * 按本运行取消接受事实的独立 sequence 升序查询，afterSequence 排他、首屏 0，limit 为正。
     * 不包含旧无请求身份入口的操作；无记录为空，不可用抛错，不能按版本漏掉无变化操作。
     */
    List<JobRunCancellation> queryRunCancellations(String runId, long afterSequence, int limit);

    /**
     * 依据存储侧时间、运行停止事实及未知历史，原子结束待领取工作。
     * 工作非 READY 或运行尚未停止时返回 false，存储失败仍须抛错。
     *
     * @param workItemId 指定工作
     * @return 本次处理成功为 true，条件不成立时为 false
     */
    boolean stopWorkItem(String workItemId);

    /**
     * 过渡入口：所给后继必须等于提供者根据当前事实计算的结果。
     * 条件结束已停止运行中的待领取工作。存在未核实历史时保留风险，正式分片以 UNKNOWN 收尾，旧任意工作保持 BLOCKED，不能仅看 READY。
     * 仅允许 CANCELLED、FAILED、BLOCKED 或 UNKNOWN；不能处理仍有有效授权的工作。
     *
     * @param workItemId 指定工作
     * @param expectedRunVersion 停止决策依据的运行版本
     * @param expectedWorkVersion 工作版本
     * @param nextState 具有事实依据的停止后继状态
     * @return 条件提交成功为 true，前提变化为 false
     * @deprecated 新调用使用 {@link #stopWorkItem(String)}，由提供者读取当前停止事实及未知历史。
     * 旧版本前提满足且工作 READY、运行未停止时，本方法抛 STATE_CONFLICT；新入口在此场景返回 false。
     */
    @Deprecated(since = "1.0.0", forRemoval = false)
    boolean stopWorkItem(String workItemId, long expectedRunVersion, long expectedWorkVersion, JobWorkItemState nextState);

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

    /**
     * 读取与 resolveWorkItem 同事务提交的处置事实，包含首次处置时间及当时结果；重放不追加记录。
     * 按 result.version 升序排他分页，版本允许不连续，不按请求身份或时间排序。
     * 查询不修改工作、运行或尝试，可信调用方负责管理访问范围。
     * 对正式 UNKNOWN，最新成功/失败确认的 request.action 才是后验业务结论，不能以 result.state 或最后一条风险记录替代。
     *
     * @param workItemId 稳定工作标识
     * @param afterVersion 排他结果版本，首屏为 0，必须非负
     * @param limit 正数条数上限
     * @return 不可变历史列表，无匹配记录时为空；非法分页为 STATE_CONFLICT，存储不可用时抛错
     */
    List<WorkItemResolution> queryWorkItemResolutions(String workItemId, long afterVersion, int limit);

    /**
     * 对已经完整建立且全部工作终态的运行进行原子汇总关闭，不覆盖已有终态。
     * 不完整集合、有效授权、待核实或可重试工作均阻止关闭；此操作必须可在重启后重复执行。
     *
     * @param runId 运行标识
     * @param expectedVersion 预期运行版本
     * @return 本次关闭成功或已经终态为 true，条件未满足为 false
     */
    boolean closeRun(String runId, long expectedVersion);

    /**
     * 读取定义的执行信息，运行受理仍须原子复核该版本。
     *
     * @param jobKey 任务身份
     * @return 执行信息视图，不存在时为 null
     */
    @Nullable JobDefinition findJob(JobKey jobKey);

    /**
     * 读取运行事实供控制与恢复判断；不可用时抛错。
     *
     * @param runId 运行标识
     * @return 运行视图，不存在时为 null
     */
    @Nullable JobRun findRun(String runId);

    /**
     * 读取工作事实及由历史投影的未核实标记。
     *
     * @param workItemId 工作标识
     * @return 工作视图，不存在时为 null
     */
    @Nullable JobWorkItem findWorkItem(String workItemId);

    /**
     * 读取本次或历史尝试，供回报幂等及迟到结果判断。
     *
     * @param attemptId 尝试标识
     * @return 尝试视图，不存在时为 null
     */
    @Nullable ExecutionAttempt findAttempt(String attemptId);

    /**
     * 按 runId 升序读取尚未结束的运行，供取消、期限处理及收尾扫描使用。
     * 扫描结果只是候选，后续条件操作必须复核当前事实；分页结束后下轮从头扫描。
     *
     * @param afterRunId 排他的上一页末尾标识，首屏为 null
     * @param limit 正数条数上限
     * @return 本页不可变结果
     */
    List<JobRun> queryOpenRuns(@Nullable String afterRunId, int limit);

    /**
     * 按 runId 升序查询任务历史。
     *
     * @param jobKey 任务身份
     * @param afterRunId 排他的上一页末尾标识，首屏为 null
     * @param limit 正数条数上限
     * @return 本页不可变结果
     */
    List<JobRun> queryRuns(JobKey jobKey, @Nullable String afterRunId, int limit);

    /**
     * 按受理时间及运行标识倒序查询，先按任务、状态和时间范围过滤再限量。
     * 不改变旧 queryRuns 的标识升序契约；不可用抛错，不伪造空结果。
     *
     * @param query 完整查询范围与排他游标；时间保留纳秒，状态反映本页读取时事实
     * @return 不可变结果，无匹配记录为空，不承诺跨页快照
     */
    List<JobRun> queryRecentRuns(JobRunQuery query);


    /**
     * 按 workItemId 升序查询运行中的工作事实，供历史查询、恢复和汇总使用。
     *
     * @param runId 运行标识
     * @param afterWorkItemId 排他的上一页末尾标识，首屏为 null
     * @param limit 正数条数上限
     * @return 本页不可变结果
     */
    List<JobWorkItem> queryWorkItems(String runId, @Nullable String afterWorkItemId, int limit);

    /**
     * 按 attemptNumber 升序查询指定工作的尝试历史。
     *
     * @param workItemId 工作标识
     * @param afterAttemptNumber 排他的上一页末尾序号，首次为 0
     * @param limit 正数条数上限
     * @return 本页不可变结果
     */
    List<ExecutionAttempt> queryAttempts(String workItemId, int afterAttemptNumber, int limit);
}
