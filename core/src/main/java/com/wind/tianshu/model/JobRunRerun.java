package com.wind.tianshu.model;

import com.wind.tianshu.model.request.RerunJobRequest;
import org.jspecify.annotations.NullMarked;

import java.time.Instant;

/**
 * 历史重跑首次受理事实；重复请求返回其中保存的原运行快照。
 *
 * @param request 首次受理的完整请求
 * @param run 首次建立的新运行快照
 * @param recordedAt 存储首次受理时间
 * @author wuxp
 * @since 2026-11-06
 */
@NullMarked
public record JobRunRerun(RerunJobRequest request, JobRun run, Instant recordedAt) {
}
