package com.wind.tianshu.spi.model;

import com.wind.tianshu.model.JobDefinition;
import org.jspecify.annotations.NullMarked;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * 调度端已经确定的运行输入。存储边界生成运行及工作标识、受理时间和初始版本。
 * 工作集合在此命令中完整给出；触发计划的推进协议在确定调度语义后单独设计。
 *
 * @param definition 本次计算所依据的定义快照，受理时仍须核对当前版本及启停状态
 * @param triggerId 任务范围内稳定的触发身份，人工和周期来源须区分命名空间
 * @param scheduledAt 原计划时间；人工触发由入口为该请求确定并在重试时复用
 * @param workItems 完整工作输入，工作名称不得重复
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record AcceptJobRunRequest(JobDefinition definition, String triggerId, Instant scheduledAt,
                                  List<JobWorkInput> workItems) {

    public AcceptJobRunRequest {
        workItems = List.copyOf(workItems);
        Set<String> workKeys = new HashSet<>();
        for (JobWorkInput work : workItems) {
            if (!workKeys.add(work.workKey())) {
                throw new IllegalArgumentException("同一运行中的工作名称不能重复");
            }
        }
    }
}
