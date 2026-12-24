package com.wind.tianshu.core.client;

import com.wind.tianshu.core.definition.WindJobDefinition;
import com.wind.tianshu.core.enums.RerunScope;
import com.wind.tianshu.core.exception.WindJobException;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;

/**
 * 面向单一应用（{@code appCode}）的作业生命周期与运行管控客户端接口。
 *
 * <p>职责与调用边界：
 * <ul>
 *   <li>提供作业定义的保存、启停、删除，以及运行的手动触发、取消、重跑与状态查询能力；</li>
 *   <li>所有写操作均为单次同步请求，网络超时不代表服务端未受理；重试手动触发或重跑时应传入稳定的 {@code requestId} 实现服务端幂等去重；</li>
 *   <li>查询目标不存在时返回 {@link Optional#empty()}，其余契约拒绝、版本冲突或传输故障均抛出 {@link WindJobException}。</li>
 * </ul>
 */
@NullMarked
public interface WindJobClient {

    /**
     * 保存作业定义，默认以新配置覆盖已有同名作业。
     *
     * @param definition 待保存的完整作业定义
     * @return 服务端当前生效的作业状态视图（含配置版本号与下次计划触发时间）
     */
    default WindJobView saveJob(WindJobDefinition definition) {
        return saveJob(definition, true);
    }

    /**
     * 按作业编码创建或更新配置，已存在的在途运行仍使用创建时刻冻结的定义快照。
     *
     * @param definition 待保存的完整作业定义
     * @param overwrite  为 {@code false} 时若同名作业已存在则保留服务端既有配置
     * @return 服务端实际生效的作业状态视图（{@code overwrite = false} 命中既有作业时返回原配置视图）
     */
    WindJobView saveJob(WindJobDefinition definition, boolean overwrite);

    /**
     * 启用作业自动计划调度。
     *
     * @param jobCode 应用内作业编码
     */
    void enableJob(String jobCode);

    /**
     * 停用后续自动计划调度并清空缓冲计划，已创建的运行继续执行，仍允许手动触发。
     *
     * @param jobCode 应用内作业编码
     */
    void disableJob(String jobCode);

    /**
     * 删除作业定义并保留历史运行与操作审计记录。
     *
     * @param jobCode 应用内作业编码
     * @throws WindJobException 作业不存在或仍有未结束的活动运行
     */
    void deleteJob(String jobCode);

    /**
     * 按作业默认参数立即手动触发，每次调用生成独立运行。
     *
     * @param jobCode 应用内作业编码
     * @return 本次创建的运行标识
     */
    default String triggerJob(String jobCode) {
        return triggerJob(jobCode, Map.of(), null, null);
    }

    /**
     * 动态覆盖同名默认参数后立即手动触发。
     *
     * @param jobCode    应用内作业编码
     * @param parameters 本次运行动态覆盖参数
     * @param requestId  幂等请求号，为 {@code null} 时不跨调用去重
     * @return 新建或重放命中的运行标识
     */
    default String triggerJob(String jobCode, Map<String, Object> parameters, @Nullable String requestId) {
        return triggerJob(jobCode, parameters, null, requestId);
    }

    /**
     * 按给定参数与延迟时长手动触发作业。原运行仍保留时可使用同一 {@code requestId} 重放。
     * 运行清理后防重记录一并失效，重试前须核对业务结果。
     *
     * @param jobCode    应用内作业编码，最多 256 字符
     * @param parameters 本次运行动态覆盖参数
     * @param delay      从受理到允许领取的非负延迟时长，{@code null} 表示立即可领取
     * @param requestId  幂等请求号，最多 256 字符，为 {@code null} 时不跨调用去重
     * @return 新建或重放命中的运行标识
     * @throws IllegalArgumentException 延迟为负或标识不合法
     */
    String triggerJob(String jobCode, Map<String, Object> parameters, @Nullable Duration delay,
                      @Nullable String requestId);

    /**
     * 请求取消正在执行的运行：立即取消待领取分片，执行中分片通过心跳下发协作停止指令。
     *
     * @param runId  本应用下的运行标识
     * @param reason 供审计记录的取消原因，可空
     */
    void cancelRun(String runId, @Nullable String reason);

    /**
     * 按指定分片范围重跑已结束的历史运行，每次调用创建独立重跑请求。
     *
     * @param runId 已结束的源运行标识
     * @param scope 重跑范围（{@link RerunScope#ALL} 全量或 {@link RerunScope#UNSUCCEEDED} 仅未成功分片）
     * @return 新创建的运行标识
     * @throws WindJobException 源运行尚未结束、无符合条件分片或广播目标离线
     */
    default String rerun(String runId, RerunScope scope) {
        return rerun(runId, scope, null);
    }

    /**
     * 沿用源运行冻结的定义、合并参数和 {@code scheduledAt} 计划时间重跑。
     *
     * <p>{@link RerunScope#UNSUCCEEDED} 保留原未成功分片（{@code FAILED} 与 {@code CANCELLED}）的序号、总片数和映射参数；
     * 广播模式全量重跑重新采样当前在线节点，局部重跑要求原目标节点仍在线。
     * 源运行和重跑记录均保留时可使用同一 {@code requestId} 幂等重试，源运行已清理时返回不存在。
     *
     * @param runId     已结束的源运行标识
     * @param scope     重跑分片范围
     * @param requestId 幂等请求号，为 {@code null} 时不跨调用去重
     * @return 新建或重放命中的运行标识
     * @throws WindJobException 源运行尚未结束、无符合条件分片或广播目标不可用
     */
    String rerun(String runId, RerunScope scope, @Nullable String requestId);

    /**
     * 查询指定作业当前生效的定义与计划游标视图。
     *
     * @param jobCode 应用内作业编码
     * @return 作业状态视图，不存在时返回 {@link Optional#empty()}
     */
    Optional<WindJobView> findJob(String jobCode);

    /**
     * 查询本应用下单次运行的状态视图。
     *
     * @param runId 运行标识
     * @return 运行状态视图，不存在或不属于本应用时返回 {@link Optional#empty()}
     */
    Optional<WindJobRunView> findRun(String runId);
}
