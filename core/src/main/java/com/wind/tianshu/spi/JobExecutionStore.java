package com.wind.tianshu.spi;

import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.LeaseRenewal;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.List;

/**
 * 执行授权及收尾的原子存储操作。授权、工作后继和适用回执必须在同一存储边界核对并提交。
 * 写入依据持久身份、冻结策略和存储时间，快照查询不能代替授权检查。不可用时明确抛出 SchedulerException。
 * 存储不执行业务处理器，不跨业务执行持有事务。
 *
 * @author wuxp
 * @since 2026-12-21
 */
@NullMarked
public interface JobExecutionStore {

    /**
     * 只领取固定分片工作，不得将旧任意工作映射为分片。领取和旧协议共享请求身份作用域；
     * 已发授权的同请求仅在整个批次授权和绑定仍有效且同任务无其它未收尾运行/授权时重放原批次及原到期时间；
     * 重放前须核对回执与实际任务、运行、工作范围、尝试代次和首次租约。错配或重复工作报告 STATE_CONFLICT。
     * 续租不延长原领取请求的重放期限。原批不能以当前任务配置重建，也不能拆批补发。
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
     * 依据存储侧时间、运行停止事实及未知历史，原子结束待领取工作。
     * 工作非 READY 或运行尚未停止时返回 false，存储失败仍须抛错。
     *
     * @param workItemId 指定工作
     * @return 本次处理成功为 true，条件不成立时为 false
     */
    boolean stopWorkItem(String workItemId);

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
}
