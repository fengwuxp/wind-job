package com.wind.tianshu.model;

import com.wind.tianshu.model.request.ChangeJobStateRequest;
import org.jspecify.annotations.NullMarked;

import java.time.Instant;

/**
 * 与状态及计划同事务保存的接受事实，包括目标状态已经满足的操作。
 *
 * @param sequence 本任务状态操作从 1 开始的审计序号，与定义版本无关；重放不增加序号
 * @param request 首次接受的完整请求
 * @param before 操作前的定义快照
 * @param after 操作后快照，也是原请求重放结果；无变化时与 before 相同
 * @param recordedAt 首次接受时的存储时间，不因重放刷新
 * @author wuxp
 * @since 2026-11-02
 */
@NullMarked
public record JobStateChange(long sequence, ChangeJobStateRequest request, JobDefinition before,
                             JobDefinition after, Instant recordedAt) {
}
