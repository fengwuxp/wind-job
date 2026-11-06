package com.wind.tianshu.server;

import com.wind.tianshu.model.JobKey;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Instant;

/**
 * 本 Server 实例后台完整扫描轮次的不可变观察，不是持久审计、执行授权或集群健康结论。
 *
 * @param kind 扫描种类，两类驱动独立更新
 * @param state 当前或最近一次后台轮次状态
 * @param startedAt 本轮开始时刻；尚未开始时为 null
 * @param finishedAt 本轮扫描处理结果发布时刻；尚未开始或处理仍在途时为 null。
 *                   FAILED 先发布再同步回调，非空不证明诊断回调或线程已退出，整体退出须另行等待确认
 * @param lastSucceededAt 最近完整遍历且没有局部拒绝的结束时刻，失败和停止不刷新
 * @param examined 本轮已进入处理的顶层任务或运行数量，包含隔离拒绝，不是实际受理或业务成功数量
 * @param rejected 本轮被隔离并继续扫描的领域异常数量
 * @param failure 本轮最后一条受控失败摘要；不保存异常对象、消息或原因
 * @author wuxp
 * @since 2026-11-06
 */
@NullMarked
public record ScanObservation(Kind kind, State state, @Nullable Instant startedAt, @Nullable Instant finishedAt,
                              @Nullable Instant lastSucceededAt, long examined, long rejected, @Nullable Failure failure) {

    /** 后台驱动种类，不包括调用方手动执行的单页扫描。 */
    public enum Kind {
        /** 到期计划与补偿触发的遍历。 */
        SCHEDULING,
        /** 开放运行、失效授权与收尾的遍历。 */
        RECONCILIATION
    }

    /** 状态只描述本轮扫描；停止请求本身不会把在途轮次提前变为已结束。 */
    public enum State {
        /** 本实例尚未进入后台轮次。 */
        NOT_STARTED,
        /** 当前轮次在途，尚无本轮结束时刻。 */
        RUNNING,
        /** 完整遍历至空末页，且没有局部隔离错误。 */
        SUCCEEDED,
        /** 完整遍历，但隔离了一个或多个目标错误。 */
        PARTIAL,
        /** 整轮异常中止；RuntimeException 沿原节奏等待下一轮。 */
        FAILED,
        /** 因停止请求实际退出了本轮，不代表所有宿主资源均已退出。 */
        INTERRUPTED
    }

    /**
     * 仅供故障定位的受控摘要，原始原因由本地诊断回调单独接收。
     * @param code SchedulerError 名称，未分类异常为 UNEXPECTED
     * @param type 异常类型名称，不包含原始异常正文
     * @param jobKey 已定位的任务，读取候选失败时可能为 null
     * @param runId 已定位的运行，计划扫描及读取运行候选失败时为 null
     */
    public record Failure(String code, String type, @Nullable JobKey jobKey, @Nullable String runId) {
    }
}
