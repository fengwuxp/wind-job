package com.wind.tianshu;

import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.JobConfigurationChange;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobRunCancellation;
import com.wind.tianshu.model.JobRunRerun;
import com.wind.tianshu.model.JobStateChange;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.WorkItemResolution;
import com.wind.tianshu.model.WorkerObservation;
import com.wind.tianshu.model.query.JobRunQuery;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.List;

/**
 * 任务管理和存储提供者共用的只读查询。调用方先核对应用范围和父子归属。
 * 单项不存在返回 null，分页无记录返回空列表。存储不可用必须报告失败，不得伪造不存在或空页。
 * 查询结果只反映读取时刻，不能作为下一次写入或执行授权的依据。
 *
 * @author wuxp
 * @since 2026-12-21
 */
@NullMarked
public interface WindJobQueries {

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

    /** 查询重跑新运行的首次受理审计；普通运行或不存在为 null，不可用抛错；操作者声明不构成认证。 */
    @Nullable JobRunRerun findRunRerun(String runId);

    /**
     * 查询带请求身份的取消接受事实；afterSequence 排他，首屏为 0，limit 必须为正。
     * 按本运行独立审计序号升序，包括已取消或终态时的无变化操作，不补造旧入口历史。
     * 返回不可变列表；不存在为空，不可用抛错。
     */
    List<JobRunCancellation> queryRunCancellations(String runId, long afterSequence, int limit);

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
