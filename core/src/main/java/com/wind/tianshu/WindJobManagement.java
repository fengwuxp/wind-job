package com.wind.tianshu;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.request.CancelJobRunRequest;
import com.wind.tianshu.model.request.ChangeJobStateRequest;
import com.wind.tianshu.model.request.RerunJobRequest;
import com.wind.tianshu.model.request.ResolveWorkItemRequest;
import com.wind.tianshu.model.request.UpdateJobRequest;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.Map;

/**
 * 固定分片任务的管理与查询。普通任务使用单个分片，受理后由调度端生成完整工作范围。
 * 状态变更和取消使用带请求身份的命令。操作者字段不代表已认证身份，访问范围由外围核对。
 * 失败由 SchedulerException 区分。
 *
 * @author wuxp
 * @since 2026-12-21
 */
@NullMarked
public interface WindJobManagement extends WindJobQueries {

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

    /**
     * 带版本及请求身份接受取消并记录审计，先重放原请求，再核对首次运行版本。
     * 已取消或终态运行保持原意图、结果和版本，但记录本次接受；返回不表示业务已停止。
     * 同请求不同内容冲突；重放返回首次 after 快照，查询当前事实应另用 findRun。
     */
    JobRun cancelRun(CancelJobRunRequest request);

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
}
