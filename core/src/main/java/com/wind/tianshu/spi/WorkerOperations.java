package com.wind.tianshu.spi;

import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.WorkerStatus;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.LeaseRenewal;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import org.jspecify.annotations.NullMarked;

import java.util.List;

/**
 * 常驻 Worker 的分片执行协议。寻址、认证及传输由外围负责，协议本身不绑定 HTTP、K8s 或注册中心。
 * 执行和续租线程可并发调用。失败通过 SchedulerException 区分不可用、失效和冲突。
 *
 * @author wuxp
 * @since 2026-12-21
 */
@NullMarked
public interface WorkerOperations {

    /**
     * 声明本地处理器的稳定安全上限；应用范围由宿主的可信内网或可选认证边界约束，声明字段本身不是凭据。
     */
    void declareHandler(String application, String handlerKey, HandlerCapability capability);

    /**
     * 上报完整实例观察；同一序号同内容幂等，旧序号忽略，不刷新观察时间。
     * 新序号不能回退生命周期阶段；相同序号不同内容报告冲突。
     * 本操作不登记认证会话，不发放/延长执行权；观察失败不能改写业务结果。
     */
    void reportWorkerStatus(WorkerStatus status);

    /**
     * 领取固定分片，使用与旧领取相同的请求身份作用域。非空批次仅在全部授权仍有效时重放原批次及原期限；
     * 任一失效时整个批次报告 EXECUTION_EXPIRED；同任务存在其它未收尾运行/授权或旧任意工作风险时报告 STATE_CONFLICT，均不返回缩减批次或新授权；
     * 相同身份不可跨旧协议重用。每次响应携带本次存储侧授权校验时间，重放保持原授权和期限并刷新时间样本；
     * 不得根据调用端或 Server 本地时钟补造缺失样本。空领取不建立回执，通信失败必须抛错。
     */
    List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request);

    /**
     * 对新协议授权获取开始许可；重复相同请求只在授权仍有效时返回，不延长租约。
     * 返回许可只表示允许执行，不证明业务已经开始。
     */
    LeaseRenewal startAttempt(String attemptId, String workerId, String startRequestId);

    /**
     * 仅在未提交开始许可请求时，确认新协议授权尚未开始并释放。
     * 相同请求可重放；操作不代表旧执行风险已解除。
     */
    void releaseNotStarted(String attemptId, String workerId, String releaseRequestId, String reason);

    /**
     * 续租当前有效授权；不得复活过期授权或突破固定执行期限。
     * 停止请求通过返回值协作传递，不据此认定 Handler 已退出；响应包含本次存储侧时间样本。
     *
     * @param attemptId 本次尝试身份
     * @param workerId 获授权的 Worker 进程身份
     * @return 存储确认的到期点和停止请求
     */
    LeaseRenewal renew(String attemptId, String workerId);

    /**
     * 确认本次执行结果。相同已接受回报重放成功，即使授权随后已经过期。
     * 首次回报必须持有有效授权；迟到旧结果和冲突内容不得覆盖新尝试。
     * 回报确认后若收尾暂时不可用，由恢复扫描或原请求重放补齐。成功返回不承诺整轮已经关闭。
     *
     * @param request 结果及授权身份
     */
    void report(ReportExecutionRequest request);
}
