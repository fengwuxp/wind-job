package com.wind.tianshu;

import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import org.jspecify.annotations.NullMarked;

/**
 * 兼容已有 Java 调用方的调度入口。新增管理接入使用 {@link WindJobManagement}。
 * 下列启停、退役和取消没有请求身份，不能生成带操作者的审计。待旧调用方迁移后再评估移除。
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public interface WindJobScheduler extends WindJobManagement {

    /**
     * 条件暂停新运行受理并清除待补偿计划；已受理运行及其合法重试继续执行。
     *
     * @param jobKey 任务身份
     * @param expectedVersion 读取定义时取得的版本
     * @return 暂停后的定义视图，版本前提变化时报告冲突
     */
    JobDefinition pauseJob(JobKey jobKey, long expectedVersion);

    /**
     * 条件恢复任务受理；周期计划从存储当前时刻之后重算，不补暂停期间的时点。
     *
     * @param jobKey 任务身份
     * @param expectedVersion 读取定义时取得的版本
     * @return 恢复后的定义视图，退役定义不能恢复
     */
    JobDefinition resumeJob(JobKey jobKey, long expectedVersion);

    /**
     * 条件退役定义，保留历史和已有运行；需要取消已有运行时应单独发起取消。
     *
     * @param jobKey 任务身份
     * @param expectedVersion 读取定义时取得的版本
     * @return 退役后的定义视图
     */
    JobDefinition retireJob(JobKey jobKey, long expectedVersion);

    /**
     * 请求取消指定运行。返回只确认控制请求已处理；历史未知必须保留待核实。
     * 重复取消幂等；终态运行返回已有事实，不能被覆盖成取消。
     *
     * @param runId 运行标识
     * @return 包含取消意图或已有终态的运行视图
     */
    JobRun cancelRun(String runId);
}
