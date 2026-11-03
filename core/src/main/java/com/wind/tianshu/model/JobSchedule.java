package com.wind.tianshu.model;

import com.wind.tianshu.enums.MisfirePolicy;
import org.jspecify.annotations.NullMarked;

import java.time.ZoneId;
import java.util.Objects;

/**
 * 周期计划的配置值，不保存扫描游标或独立触发实体。
 *
 * @param cron 六字段含秒的 Cron 表达式，不支持宏或年份字段；完整语法由同一计划计算适配验证
 * @param zoneId 显式 IANA 时区或 UTC，不使用机器默认时区
 * @param misfirePolicy 错过多个时点或被未结束运行阻挡时的处理
 * @author wuxp
 * @since 2026-10-30
 */
@NullMarked
public record JobSchedule(String cron, String zoneId, MisfirePolicy misfirePolicy) {

    public JobSchedule {
        cron = cron.trim().replaceAll("\\s+", " ");
        if (cron.split(" ").length != 6) {
            throw new IllegalArgumentException("Cron 必须包含六个字段，不支持宏或年份");
        }
        ZoneId.of(zoneId);
        Objects.requireNonNull(misfirePolicy, "漏触发策略不能为空");
    }
}
