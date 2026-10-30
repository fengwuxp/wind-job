package com.wind.tianshu.spi;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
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
 * 持久化执行事实的原子能力。调度运行时决定策略，适配器兑现当前状态、版本、授权及事务条件。
 * 所有到期判断使用存储侧一致时间；瞬时错误使用 SchedulerException，不能伪装成条件不满足。
 * 存储不包含业务执行代码，不跨 Handler 调用持有事务；请求去重须保留内容与原结果。
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public interface SchedulerStore {

    /**
     * 记录可信应用的稳定处理器声明；相同声明幂等，不同内容冲突。
     * 应用信任边界由宿主的可信内网或可选认证适配承担；声明字段本身不是认证凭据。
     */
    void declareHandler(String application, String handlerKey, HandlerCapability capability);

    /**
     * 创建任务执行定义，初始版本由存储生成；不附带 Cron 或工作生成策略。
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
     * 创建具有固定分片配置的定义。相同内容重放返回原定义，不同内容报告冲突。
     * 此重载不会把旧任意工作定义转换为分片定义。
     */
    JobDefinition createJob(JobKey key, String handlerKey, String parameters, ExecutionPolicy executionPolicy, JobDefinitionState initialState, Sharding sharding);

    /**
     * 使用当前持久定义受理运行并在同一事务中冻结配置、有效参数和完整分片集合。
     * 首次受理检查定义版本、启停、已有开放运行和未解除的旧执行风险；旧策略允许未知恢复也不能代替跨运行风险核实。
     * 无版本定义可在新运行受理时按可信应用声明冻结处理器能力，不改写定义或已受理运行。
     * 显式触发的相同身份重放比较原始参数，
     * 不同参数或与旧工作协议共用触发身份均报告冲突；重放不重新检查版本或重新计算计划时间。
     * null 参数表示使用定义默认值，周期触发身份及其幂等语义尚未定义。
     */
    JobRun acceptShardRun(JobKey key, long expectedVersion, String triggerId, Instant scheduledAt, @Nullable String parameters);

    /**
     * 只领取固定分片工作，不得将旧任意工作映射为分片。领取和旧协议共享请求身份作用域；
     * 已发授权的同请求仅在整个批次授权和绑定仍有效且其他运行无未知执行风险时重放原批次及原到期时间；
     * 任一失效则整个批次报告 EXECUTION_EXPIRED，发现其他运行的未知执行风险则报告状态冲突；
     * 跨协议复用同一身份须拒绝。
     * 同一批的 storeTime 使用本次事务中的同一次存储时间样本；重放不延长授权，但必须重新采样。
     * 空领取不保存回执，可再次轮询；授权仍受租约与运行期限约束。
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
     * 原子受理运行及完整工作集合。先按任务和 triggerId 查重，已受理时返回原运行。
     * 去重不能因重新加载了定义或重新计算工作输入而否认此前受理；入口负责稳定绑定原始触发身份。
     * 首次受理核对当前定义版本、启停及适用并发条件，并原子检查此前运行的未核实执行风险，
     * 包括尚未被扫描为过期的失效授权；运行结束、确认业务结果或旧策略允许未知恢复均不能代替风险核实。
     * 在新旧处理器的跨运行安全能力尚无法核实前，任何未解除的旧执行风险都会阻止新运行。
     * 默认同一任务仅允许一个 OPEN 运行，不受 replaySafe 策略影响。
     * 本契约不包含尚未确定的周期计划推进协议。
     * 当前命令只接受已经完整确定的工作集合，不代表动态生成协议。
     *
     * @param request 冻结定义及完整工作输入
     * @return 实际已持久化运行，可能是去重命中的原运行
     */
    JobRun acceptRun(AcceptJobRunRequest request);

    /**
     * 原子保存领取请求及授权批次；筛选可领取工作、创建尝试、递增代次须一起提交。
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
     * 首次回报须持有有效授权；不可重试的失败不能自动重试。异常或停止不代表外部副作用已回滚。
     *
     * @param request 执行事实，失败是否可重试由执行者明确报告
     */
    void reportAttempt(ReportExecutionRequest request);

    /**
     * 过渡入口：原子确认结果并推进工作。先返回已接受的重复回报，再检查本次条件；冲突结果不可覆盖。
     * 首次提交的 nextState 必须与提供者决策一致；不再允许调用方自行选择后继。
     * 首次确认须同时核对有效授权、运行和工作版本；READY 后继仅在未停止且预算、期限允许时成立。
     * FAILED/CANCELLED 后继不能隐藏任何相关未核实执行，未知须保留 BLOCKED；不得改写历史尝试。
     * READY 的可领取时间由提交边界按当前存储时间与运行快照的 retryDelay 计算，调用方不传绝对时间。
     *
     * @param request 回报事实
     * @param expectedRunVersion 本次策略判断依据的运行版本
     * @param expectedWorkVersion 本次策略判断依据的工作版本
     * @param nextState 调度运行时选定的合法工作后继状态
     * @return 提交或相同回报重放成功为 true；版本前提变化为 false，调用方须重读重算
     */
    boolean completeAttempt(ReportExecutionRequest request, long expectedRunVersion, long expectedWorkVersion,
                            JobWorkItemState nextState);

    /**
     * 原子回收过期的当前尝试，依据持久事实及冻结策略决定后继；未到期或非当前授权时返回 false。
     * 未确认执行始终保留风险，重复扫描不改变结果或延迟时间。
     *
     * @param attemptId 被回收的尝试身份
     * @param workerId 原获授权的进程身份
     * @return 本次回收成功为 true，条件不成立为 false
     */
    boolean expireAttempt(String attemptId, String workerId);

    /**
     * 过渡入口：首次提交时所给后继必须等于提供者根据当前事实计算的结果。
     * 原子回收已过期的当前尝试并保留 EXPIRED 历史；提交时重新检查当前到期条件，避免覆盖并发续租。
     * 仅允许推进到 READY 或 BLOCKED；安全重试不清除旧尝试的未核实事实。
     * READY 的可领取时间与回收结果在同一提交边界内根据冻结 retryDelay 生成。
     *
     * @param attemptId 被回收的尝试身份
     * @param workerId 原获授权的进程身份
     * @param expectedRunVersion 恢复决策依据的运行版本
     * @param expectedWorkVersion 恢复决策依据的工作版本
     * @param nextState READY 或 BLOCKED
     * @return 回收成功为 true，当前授权或版本条件已变化为 false
     */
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
     * 依据存储侧时间、运行停止事实及未知历史，原子结束待领取工作。
     * 工作非 READY 或运行尚未停止时返回 false，存储失败仍须抛错。
     *
     * @param workItemId 指定工作
     * @return 本次处理成功为 true，条件不成立时为 false
     */
    boolean stopWorkItem(String workItemId);

    /**
     * 过渡入口：所给后继必须等于提供者根据当前事实计算的结果。
     * 条件结束已停止运行中的待领取工作。存在未核实历史时必须保留 BLOCKED，不能仅看 READY。
     * 仅允许 CANCELLED、FAILED 或 BLOCKED；不能处理仍有有效授权的工作。
     *
     * @param workItemId 指定工作
     * @param expectedRunVersion 停止决策依据的运行版本
     * @param expectedWorkVersion 工作版本
     * @param nextState 具有事实依据的停止后继状态
     * @return 条件提交成功为 true，前提变化为 false
     */
    boolean stopWorkItem(String workItemId, long expectedRunVersion, long expectedWorkVersion, JobWorkItemState nextState);

    /**
     * 原子保存核实处置及工作变化；先识别相同请求，再检查版本、授权范围和运行控制条件。
     * 重试不能突破预算或停止条件；历史尝试及原处置依据必须保留。
     * 业务结果确认本身不证明旧执行不再产生副作用，不能仅因此清除未核实执行风险。
     * CONFIRM_EXECUTION_SAFE 仅在无活动授权且风险存在时记录全部旧执行不再产生冲突的核实依据，
     * 清除风险但不更改业务状态、运行终态或历史尝试；已结束工作也可核实。
     *
     * @param request 可信调用边界确认的处置请求
     * @return 实际提交或幂等命中的工作结果
     */
    JobWorkItem resolveWorkItem(ResolveWorkItemRequest request);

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
