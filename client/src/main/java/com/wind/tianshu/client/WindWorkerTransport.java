package com.wind.tianshu.client;

import com.wind.tianshu.core.protocol.WindProtocolException;
import com.wind.tianshu.core.protocol.WorkerCompleteRequest;
import com.wind.tianshu.core.protocol.WorkerHeartbeatRequest;
import com.wind.tianshu.core.protocol.WorkerHeartbeatResponse;
import com.wind.tianshu.core.protocol.WorkerPollRequest;
import com.wind.tianshu.core.protocol.WorkerPollResponse;
import com.wind.tianshu.core.protocol.WorkerRegisterRequest;
import com.wind.tianshu.core.protocol.WorkerRegisterResponse;
import org.jspecify.annotations.NullMarked;

import java.io.IOException;

/**
 * Worker 面向调度中心副本集群的单向并发传输端口抽象。
 *
 * <p>职责与容错边界：
 * <ul>
 *   <li>封装 {@code register / poll / heartbeat / complete} 四大通信原语的协议编解码、鉴权头注入、多地址故障切换与长连接周期轮换；</li>
 *   <li>实现类必须保证线程安全，支持心跳续租、长轮询拉取与多个分片的完成回报并行调用；</li>
 *   <li>抛出 {@link IOException} 不代表服务端未落库，上层会话须依赖注册幂等、心跳序号水位与完成代次围栏（{@code 409 LEASE_FENCED}）安全恢复；</li>
 *   <li>服务端明确拒绝时抛出携带 {@code ProtocolErrorCode} 的 {@link WindProtocolException}，仅 {@code WORKER_UNREGISTERED} 触发会话重注册。</li>
 * </ul>
 */
@NullMarked
public interface WindWorkerTransport extends AutoCloseable {

    /**
     * 登记进程并同步代码定义，相同配置可重复提交。
     *
     * @param request 进程身份、处理能力及作业定义
     * @return 续租参数
     * @throws IOException 通信失败
     * @throws WindProtocolException 服务端拒绝
     * @throws InterruptedException 等待被中断
     */
    WorkerRegisterResponse register(WorkerRegisterRequest request) throws IOException, InterruptedException;

    /**
     * 长轮询并取得本次授予的租约。丢失的响应依靠后续心跳或租约过期回收。
     *
     * @param request 空闲容量和最大等待时间
     * @return 已领取的任务，等待超时可为空列表
     * @throws IOException 通信失败
     * @throws WindProtocolException 服务端拒绝
     * @throws InterruptedException 等待被中断
     */
    WorkerPollResponse poll(WorkerPollRequest request) throws IOException, InterruptedException;

    /**
     * 按当前注册会话递增的序号提交完整在途快照及日志。
     *
     * @param request 当前进程的在途快照
     * @return 与尝试标识绑定的控制指令，顺序不限
     * @throws IOException 通信失败
     * @throws WindProtocolException 服务端拒绝
     * @throws InterruptedException 等待被中断
     */
    WorkerHeartbeatResponse heartbeat(WorkerHeartbeatRequest request) throws IOException, InterruptedException;

    /**
     * 幂等提交终态。即使越过租约截止时间，仍由服务端按持有者和代次裁决。
     *
     * @param request 领取时的身份和本次结果
     * @return 服务端采纳返回 true，租约已被结算或改派返回 false，两者均无需重试
     * @throws IOException 通信失败
     * @throws WindProtocolException 服务端拒绝，围栏拒绝除外
     * @throws InterruptedException 等待被中断
     */
    boolean complete(WorkerCompleteRequest request) throws IOException, InterruptedException;

    @Override
    void close();
}
