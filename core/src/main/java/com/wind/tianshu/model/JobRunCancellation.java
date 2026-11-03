package com.wind.tianshu.model;

import com.wind.tianshu.model.request.CancelJobRunRequest;
import org.jspecify.annotations.NullMarked;

import java.time.Instant;

/**
 * 与取消意图同事务保存的接受事实；已取消或终态运行也可留下无状态变化的接受记录。
 *
 * @param sequence 本运行取消操作从 1 开始的审计序号，与运行版本无关；重放不增加序号
 * @param request 首次接受的完整请求
 * @param before 操作前的运行快照
 * @param after 操作后快照，也是原请求重放结果；不表示业务已退出或改写既有结果
 * @param recordedAt 首次接受时的存储时间，不因重放刷新
 * @author wuxp
 * @since 2026-11-02
 */
@NullMarked
public record JobRunCancellation(long sequence, CancelJobRunRequest request, JobRun before,
                                 JobRun after, Instant recordedAt) {
}
