package com.wind.tianshu;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.List;

/**
 * 供业务和管理调用方使用的调度能力。调用方必须处于可信应用作用域，失败使用 SchedulerException 明确区分。
 * 此能力负责已登记任务的运行控制与历史查询；受理时由提供者生成完整分片。
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public interface WindJobScheduler {

    /**
     * 创建任务执行定义，初始版本由存储生成；默认使用单个逻辑分片。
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

    /** 创建固定分片任务定义；不同的已有定义内容应报告冲突。 */
    JobDefinition createJob(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy, JobDefinitionState initialState, Sharding sharding);

    /**
     * 显式受理一轮运行；先识别已受理请求，再检查首次受理的启停和并发前提。
     * 请求身份在任务范围内唯一，重放返回原运行，不读取新定义重新执行。
     *
     * @param jobKey 任务身份
     * @param requestId 本次人工触发的稳定请求身份
     * @param parameters 本次业务输入，null 表示使用定义默认输入，非 null 时整体覆盖
     * @return 已持久化的运行，不表示已经开始执行
     */
    JobRun triggerJob(JobKey jobKey, String requestId, @Nullable String parameters);

    /**
     * 条件暂停新运行受理；已受理运行及其合法重试继续执行。
     *
     * @param jobKey 任务身份
     * @param expectedVersion 读取定义时取得的版本
     * @return 暂停后的定义视图，版本前提变化时报告冲突
     */
    JobDefinition pauseJob(JobKey jobKey, long expectedVersion);

    /**
     * 条件恢复任务受理；是否补跑错过周期由任务的触发策略决定。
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
     * 处置待核实工作；操作需授权、依据及版本条件，不修改旧尝试结果。
     * 原运行的预算耗尽、已经取消或超期时不能通过人工重试绕过限制。
     * 已终态工作仍可单独核实旧执行风险；此操作不改变业务终态或历史尝试。
     *
     * @param request 处置动作及依据
     * @return 处置后的工作视图；重复相同请求返回原处置结果
     */
    JobWorkItem resolveWorkItem(ResolveWorkItemRequest request);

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
     * 按 runId 升序分页查询任务运行历史，不承诺与计划时间排序相同。
     *
     * @param jobKey 任务身份
     * @param afterRunId 排他的上一页末尾标识，首屏为 null
     * @param limit 正数条数上限
     * @return 本页不可变结果
     */
    List<JobRun> queryRuns(JobKey jobKey, @Nullable String afterRunId, int limit);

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
