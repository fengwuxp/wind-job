package com.wind.job.core;

import org.jspecify.annotations.NullMarked;

/**
 * 业务任务处理器的根抽象接口（解耦“执行逻辑”与“调度配置”）。
 *
 * <p>核心职责与接入契约：
 * <ul>
 *   <li><b>一码多配</b>：仅实现本接口（不实现 {@link WindJob}）的纯处理器只在 Worker 启动时向调度中心声明可执行能力，
 *       不会自动创建默认作业；运维或业务方可通过控制台或 {@code WindJobClient} 绑定同一 {@link #getName()} 创建多份不同参数、不同周期的作业；</li>
 *   <li><b>并发无状态</b>：同一处理器实例可被同一运行的不同分片、或重叠运行并发调用，执行期游标与临时变量必须保存在方法栈局部变量中；</li>
 *   <li><b>至少一次与业务幂等</b>：调度内核通过租约代次围栏隔离调度状态，但在进程宕机、网络分区或重跑场景下无法撤销已发生的外部副作用，
 *       业务侧必须依托 {@link WindJobContext#getRunId()}、{@link WindJobContext#getScheduledAt()} 与分片序号自行保证幂等；</li>
 *   <li><b>协作停止与异常语义</b>：长耗时任务应在循环安全点检查 {@link WindJobContext#isStopRequested()}；
 *       抛出 {@code WindJobNonRetryableException} 或 {@link Error} 时立即终止本分片且不再自动重试，其他异常按作业 {@code WindJobRetryPolicy} 退避重试；</li>
 *   <li><b>可观测日志贯通</b>：Worker 执行期间自动在当前线程 SLF4J MDC 中绑定并恢复 {@code traceId}、{@code wind.job.jobCode}、{@code wind.job.runId} 与 {@code wind.job.shardIndex}，
 *       业务使用标准 SLF4J 输出的线程日志会被自动按尝试代次有界采集供控制台排障。</li>
 * </ul>
 */
@NullMarked
public interface WindJobHandler {

    /**
     * 声明供作业定义引用的应用内唯一处理器名称。
     *
     * @return 非空白的稳定处理器标识，按 Unicode 码点计最多 256 个字符
     */
    String getName();

    /**
     * 同步执行分配给当前线程的单个逻辑分片。
     *
     * <p>方法返回即代表本次分片业务处理完成；若希望异步派发子任务，必须在返回前等待子任务收口。
     * 若执行期间服务端已下发取消或超时指令，即使方法正常返回，服务端与客户端仍按先发生的停止原因结算。
     *
     * @param context 本次分片执行的只读业务输入与协作停止信号
     * @throws Exception 业务处理失败时抛出；可重试异常按作业重试策略退避重跑，不可恢复错误请抛出 {@code WindJobNonRetryableException}
     */
    void execute(WindJobContext context) throws Exception;
}
