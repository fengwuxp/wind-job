package com.wind.job.server.spi;

import org.jspecify.annotations.NullMarked;

/**
 * 服务端异常终态告警通知扩展点（SPI）。
 *
 * <p>职责与边界：
 * <ul>
 *   <li>仅在调度数据库事务成功提交后由异步有界队列调用，外部通知延迟、超时或抛错绝不阻塞或回滚调度事务；</li>
 *   <li>由于多副本并发或告警重试等边界场景，接收方应可按 {@link JobAlertEvent#eventId()} 或业务运行标识做幂等处理；</li>
 *   <li>若实现类持有连接池等外部资源，可同时实现 {@link AutoCloseable}，服务端停机排空告警队列后将自动释放资源。</li>
 * </ul>
 */
@NullMarked
@FunctionalInterface
public interface WindJobAlertNotifier {

    /**
     * 投递一条已提交的异常终态告警事件。
     *
     * @param event 只读告警事件快照
     * @throws Exception 外部通知通道不可达、超时或返回非预期状态时抛出
     */
    void notify(JobAlertEvent event) throws Exception;

    /**
     * 获取不执行任何外部调用的默认空实现。
     *
     * @return 无操作告警通知器
     */
    static WindJobAlertNotifier noop() {
        return NoopJobAlertNotifier.INSTANCE;
    }
}

/**
 * 单例无操作告警通知器，便于异步派发器识别未启用状态并跳过后台线程创建。
 */
@NullMarked
enum NoopJobAlertNotifier implements WindJobAlertNotifier {

    INSTANCE;

    @Override
    public void notify(JobAlertEvent event) {
        // 未配置告警通道时不执行外部投递。
    }
}
