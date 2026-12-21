package com.wind.tianshu;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobRunRerun;
import com.wind.tianshu.model.query.JobRunQuery;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.WorkItemResolution;
import com.wind.tianshu.model.WorkerObservation;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.JobConfigurationChange;
import com.wind.tianshu.model.JobStateChange;
import com.wind.tianshu.model.JobRunCancellation;
import com.wind.tianshu.model.request.ChangeJobStateRequest;
import com.wind.tianshu.model.request.CancelJobRunRequest;
import com.wind.tianshu.model.request.UpdateJobRequest;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.model.request.RerunJobRequest;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.Map;

/**
 * 供业务和管理调用方使用的调度能力。调用方必须处于可信应用作用域，失败使用 SchedulerException 明确区分。
 * 此能力负责已登记任务的运行控制与历史查询；受理时由提供者生成完整分片。
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public interface WindJobScheduler {

    /** 创建完整配置；相同任务同配置幂等，不能用启动默认值覆盖已有管理配置。
     * 单片身份、契约与参数总 UTF-8 输入上限为 128 KiB；超限为 REQUEST_CONFLICT。 */
    JobDefinition createJob(JobKey key, JobSpec spec, JobDefinitionState initialState);

    /**
     * 条件修改完整配置并保存变更事实；已受理 Run 保留旧快照。
     * 操作者及范围由可信管理宿主确认，不以请求中的 operatorId 作为认证。
     */
    JobDefinition updateJob(UpdateJobRequest request);

    /**
     * 带版本、请求身份和操作者声明改变定义状态，并原子记录接受事实。
     * 先识别完整原请求重放，再校验首次版本；相同状态不增加定义版本或重置计划。
     * 原请求重放返回首次 after 快照，不承诺它仍是当前定义；已有运行不受状态切换影响。
     * 操作者字段不构成认证，访问范围仍由可信管理边界确认。
     */
    JobDefinition changeJobState(ChangeJobStateRequest request);

    /**
     * 查询带请求身份的状态操作记录，包括无状态变化的接受事实，不补造旧签名的审计。
     * afterSequence 为排他游标，首屏为 0；按本任务独立审计序号升序，不能使用定义版本作游标。
     * limit 必须为正；无记录返回空列表，不可用抛错。
     */
    List<JobStateChange> queryJobStateChanges(JobKey key, long afterSequence, int limit);

    /** 查询应用内定义，按任务名升序；afterName 排他，limit 为正，不可用抛错。 */
    List<JobDefinition> queryJobs(String application, @Nullable String afterName, int limit);

    /** 分页查询 updateJob 变更，按修改后版本升序；不冒充旧启停入口的完整审计。 */
    List<JobConfigurationChange> queryJobChanges(JobKey key, long afterVersion, int limit);

    /**
     * 查询应用内实例的最后观察，按 workerId 升序分页；不提供在线或执行许可保证。
     *
     * @param application 要查询的应用，访问范围由宿主管理边界确认
     * @param afterWorkerId 排他的上一页末尾身份，首屏为 null
     * @param limit 正数条数上限
     * @return 本页观察，包含存储接收和采样时间；不可用时抛错
     */
    List<WorkerObservation> queryWorkers(String application, @Nullable String afterWorkerId, int limit);

    /**
     * 创建无周期计划的普通任务，默认使用单个逻辑分片。处理器和参数按 {@link JobSpec} 校验。
     * 相同身份和相同内容重复创建返回已有定义，已有内容不同则报告冲突，不能覆盖。
     *
     * @param key 应用内稳定任务身份
     * @param handlerKey 业务处理能力名称，由 Worker 本地绑定
     * @param parameters 编码后的任务级输入
     * @param executionPolicy 明确的执行与恢复规则
     * @param initialState ENABLED 或 PAUSED，不接受直接创建退役定义
     * @return 已持久化的定义，新建时版本为 1
     */
    default JobDefinition createJob(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy,
                                    JobDefinitionState initialState) {
        return createJob(key, handlerKey, parameters, executionPolicy, initialState, new Sharding(1, Map.of()));
    }

    /**
     * 创建无周期计划的固定分片任务，分片配置必填。配置校验、重复创建和冲突语义同
     * {@link #createJob(JobKey, JobSpec, JobDefinitionState)}。
     */
    default JobDefinition createJob(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy,
                                    JobDefinitionState initialState, Sharding sharding) {
        return createJob(key, new JobSpec(handlerKey, parameters, executionPolicy, sharding, null), initialState);
    }

    /**
     * 显式受理一轮运行；先识别已受理请求，再检查首次受理的启停和并发前提。
     * 请求身份在任务范围内唯一，重放返回原运行，不读取新定义重新执行。
     * 首次受理同任务仍有未收尾运行或授权时不重入；已收尾正式分片的历史未知不阻止后续周期。
     * 首次受理缺少兼容处理能力为 STATE_CONFLICT，有效输入超限为 REQUEST_CONFLICT，均不创建运行。
     *
     * @param jobKey 任务身份
     * @param requestId 本次人工触发的稳定请求身份
     * @param parameters 本次业务输入，null 表示使用定义默认输入，非 null 时整体覆盖
     * @return 已持久化的运行，不表示已经开始执行
     */
    JobRun triggerJob(JobKey jobKey, String requestId, @Nullable String parameters);

    /**
     * 按已结束运行快照重新受理明确分片，保留原参数/片号/总数，建立新的运行、工作和尝试身份。
     * 当前定义须启用且版本匹配；所选旧执行风险先解除，UNKNOWN 还须先核实业务结果。
     * 原请求重放返回首次受理快照；同身份改内容冲突，不能换请求身份掩盖结果未知。
     * 不读取当前配置替换来源输入，不表示业务已完成或副作用恰好一次。
     * @param request 来源、显式选片版本、当前定义版本及请求身份/操作者/原因
     * @return 首次受理的新运行快照；查看当前事实另用 findRun
     */
    JobRun rerun(RerunJobRequest request);

    /** 查询重跑新运行的首次受理审计；普通运行或不存在为 null，不可用抛错；操作者声明不构成认证。 */
    @Nullable JobRunRerun findRunRerun(String runId);

    /**
     * 条件暂停新运行受理并清除待补偿计划；已受理运行及其合法重试继续执行。
     *
     * @param jobKey 任务身份
     * @param expectedVersion 读取定义时取得的版本
     * @return 暂停后的定义视图，版本前提变化时报告冲突
     */
    JobDefinition pauseJob(JobKey jobKey, long expectedVersion);

    /**
     * 条件恢复任务受理；周期计划从存储当前时刻之后重算，不补暂停期间的时点。
     *
     * @param jobKey 任务身份
     * @param expectedVersion 读取定义时取得的版本
     * @return 恢复后的定义视图，退役定义不能恢复
     */
    JobDefinition resumeJob(JobKey jobKey, long expectedVersion);

    /**
     * 条件退役定义，保留历史和已有运行；需要取消已有运行时应单独发起取消。
     *
     * @param jobKey 任务身份
     * @param expectedVersion 读取定义时取得的版本
     * @return 退役后的定义视图
     */
    JobDefinition retireJob(JobKey jobKey, long expectedVersion);

    /**
     * 请求取消指定运行。返回只确认控制请求已处理；历史未知必须保留待核实。
     * 重复取消幂等；终态运行返回已有事实，不能被覆盖成取消。
     *
     * @param runId 运行标识
     * @return 包含取消意图或已有终态的运行视图
     */
    JobRun cancelRun(String runId);

    /**
     * 带版本及请求身份接受取消并记录审计，先重放原请求，再核对首次运行版本。
     * 已取消或终态运行保持原意图、结果和版本，但记录本次接受；返回不表示业务已停止。
     * 同请求不同内容冲突；重放返回首次 after 快照，查询当前事实应另用 findRun。
     */
    JobRun cancelRun(CancelJobRunRequest request);

    /**
     * 查询带请求身份的取消接受事实；afterSequence 排他，首屏为 0，limit 必须为正。
     * 按本运行独立审计序号升序，包括已取消或终态时的无变化操作，不补造旧入口历史。
     * 返回不可变列表；不存在为空，不可用抛错。
     */
    List<JobRunCancellation> queryRunCancellations(String runId, long afterSequence, int limit);

    /**
     * 处置待核实工作；操作需授权、依据及版本条件，不修改旧尝试结果。
     * 原运行的预算耗尽、已经取消或超期时不能通过人工重试绕过限制。
     * 已终态工作仍可单独核实旧执行风险；此操作不改变业务终态或历史尝试。
     * 正式 UNKNOWN 分片可追加成功/失败确认，保持调度状态、运行、尝试与风险标记，只递增工作版本并记录依据。
     * 更改最近业务确认结论须提供不同依据引用；同结论的新请求仍须当前版本并独立记录。
     * 新依据真实性由操作者负责，核实不授予重跑许可；原请求重放始终返回首次工作快照。
     *
     * @param request 处置动作及依据
     * @return 处置后的工作视图；重复相同请求返回原处置结果
     */
    JobWorkItem resolveWorkItem(ResolveWorkItemRequest request);

    /**
     * 查询指定工作的已提交人工处置，按处置结果版本升序；不以当前工作覆盖历史快照。
     * 访问范围由可信管理宿主确认，返回的操作人声明不构成认证。
     * UNKNOWN 的后验业务结论从最新成功/失败确认的 request.action 读取；风险解除记录不覆盖该结论。
     *
     * @param workItemId 稳定工作标识，正式分片对应 shardRunId
     * @param afterVersion 排他的上一页末条 result.version，首屏为 0，不要求版本连续
     * @param limit 正数条数上限
     * @return 不可变历史列表，无匹配记录时为空；非法分页为 STATE_CONFLICT，存储不可用时抛错
     */
    List<WorkItemResolution> queryWorkItemResolutions(String workItemId, long afterVersion, int limit);

    /**
     * 查询任务的执行信息，不可用时抛错，不能返回 null 冒充不存在。
     *
     * @param jobKey 任务身份
     * @return 任务视图，不存在时为 null
     */
    @Nullable JobDefinition findJob(JobKey jobKey);

    /**
     * 查询指定运行的持久化事实。
     *
     * @param runId 运行标识
     * @return 运行视图，不存在时为 null
     */
    @Nullable JobRun findRun(String runId);

    /**
     * 读取单个分片工作事实，用于管理详情及所属运行核对，避免逐页扫描整轮分片。
     * 调用边界根据返回的 runId 确认归属；本方法本身不把标识视为认证或授权。
     *
     * @param workItemId 持久工作标识，正式分片对应 shardRunId
     * @return 工作视图，不存在为 null；存储不可用时抛错
     */
    @Nullable JobWorkItem findWorkItem(String workItemId);

    /**
     * 按 runId 升序分页查询任务运行历史，不承诺与计划时间排序相同。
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
     * 按 workItemId 升序读取指定运行的工作历史，避免一次返回无限集合。
     *
     * @param runId 运行标识
     * @param afterWorkItemId 排他的上一页末尾标识，首屏为 null
     * @param limit 正数条数上限
     * @return 本页不可变结果，没有后续工作时为空集合
     */
    List<JobWorkItem> queryWorkItems(String runId, @Nullable String afterWorkItemId, int limit);

    /**
     * 按尝试序号升序查询历史，保留失败、过期和未知的旧尝试。
     *
     * @param workItemId 工作标识
     * @param afterAttemptNumber 排他的上一页末尾序号，首次查询为 0
     * @param limit 正数条数上限
     * @return 本页不可变结果
     */
    List<ExecutionAttempt> queryAttempts(String workItemId, int afterAttemptNumber, int limit);
}
