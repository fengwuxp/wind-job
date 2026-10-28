package com.wind.tianshu.spi;

import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ExecutionAssignment;
import com.wind.tianshu.spi.model.LeaseRenewal;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import org.jspecify.annotations.NullMarked;

import java.util.List;

/**
 * Worker 与调度端协作的协议端口。寻址、认证及传输适配位于外围，运行时不消费注册中心或 K8s 对象。
 * 失败使用 SchedulerException 区分不可用、失效和冲突；实例应允许执行与续租线程并发调用。
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public interface SchedulerClient {

    /**
     * 领取能够立即执行的工作。已经授予工作的相同请求返回原批授权，包括原到期点；过期不能隐式换一批工作。
     * 非空批次的请求内容冲突应拒绝；回执须覆盖有效授权的重放窗口。
     * 空领取不产生授权或回执，相同请求再次调用允许发现新工作。
     *
     * @param request 能力、容量和请求身份
     * @return 不可变授权列表；空列表表示当前无可领取工作，通信错误必须抛错
     */
    List<ExecutionAssignment> claim(ClaimWorkRequest request);

    /**
     * 续租当前有效授权；不得复活过期授权或突破固定执行期限。
     * 停止请求通过返回值协作传递，不据此认定 Handler 已退出。
     *
     * @param attemptId 本次尝试身份
     * @param workerId 获授权的 Worker 进程身份
     * @return 存储确认的到期点和停止请求
     */
    LeaseRenewal renew(String attemptId, String workerId);

    /**
     * 确认本次执行结果。相同已接受回报重放成功，即使授权随后已经过期。
     * 首次回报必须持有有效授权；迟到旧结果和冲突内容不得覆盖新尝试。
     *
     * @param request 结果及授权身份
     */
    void report(ReportExecutionRequest request);
}
