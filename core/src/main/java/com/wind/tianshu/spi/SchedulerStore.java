package com.wind.tianshu.spi;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.spi.model.AcceptJobRunRequest;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ExecutionAssignment;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.jspecify.annotations.NullMarked;

import java.time.Duration;
import java.util.List;

/**
 * 兼容旧 Java 入口的完整存储。只支持正式分片的新提供者实现 {@link ShardedJobStore} 即可。
 * 旧任意工作、无请求身份的治理和后继断言各有独立语义，不能通过补造分片、操作者或忽略断言适配。
 * 实际调用方迁移并验证在途授权及历史回执后，再评估旧入口退役。
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public interface SchedulerStore extends ShardedJobStore {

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
}
