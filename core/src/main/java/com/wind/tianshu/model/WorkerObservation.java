package com.wind.tianshu.model;

import org.jspecify.annotations.NullMarked;

import java.time.Duration;
import java.time.Instant;

/**
 * 存储接受的实例快照及查询时的时钟样本；避免调用方用自己的时钟计算观察时效。
 *
 * @param status 最新接受的完整快照
 * @param observedAt 接受新序号快照时的存储时间；重复或迟到上报不刷新
 * @param storeTime 本次查询的存储时间，同一页使用同一个样本
 * @author wuxp
 * @since 2026-10-30
 */
@NullMarked
public record WorkerObservation(WorkerStatus status, Instant observedAt, Instant storeTime) {

    /**
     * 判断查询时是否在指定观察窗口内；边界相等视为过期，时钟倒退保守返回 false。
     * 最近收到 STOPPED 也可以是新鲜观察，不能把返回 true 当作在线、接单或执行许可。
     *
     * @param maxAge 正数观察窗口
     * @return 快照在查询时是否仍新鲜；不是实时状态或身份认证结论
     */
    public boolean isRecent(Duration maxAge) {
        if (maxAge.isNegative() || maxAge.isZero()) {
            throw new IllegalArgumentException("观察窗口必须为正数");
        }
        return !storeTime.isBefore(observedAt) && Duration.between(observedAt, storeTime).compareTo(maxAge) < 0;
    }
}
