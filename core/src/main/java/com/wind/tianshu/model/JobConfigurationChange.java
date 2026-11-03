package com.wind.tianshu.model;

import com.wind.tianshu.model.request.UpdateJobRequest;
import org.jspecify.annotations.NullMarked;

import java.time.Instant;

/**
 * 与配置及计划状态同事务保存的修改事实；仅记录 updateJob，不伪称涵盖旧启停入口的操作者审计。
 *
 * @param request 已接受的请求，用于内容冲突判断和操作者追溯
 * @param before 修改前定义
 * @param after 修改后定义，也是相同请求重放的返回值
 * @param changedAt 存储侧提交所用时间
 * @author wuxp
 * @since 2026-10-30
 */
@NullMarked
public record JobConfigurationChange(UpdateJobRequest request, JobDefinition before, JobDefinition after, Instant changedAt) {
}
