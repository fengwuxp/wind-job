package com.wind.tianshu.spi;

import com.wind.tianshu.spi.model.AttemptOwner;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * 按尝试标识读取原始执行归属，供历史记录关联。查询不续租，也不要求该尝试仍是当前授权。
 *
 * @author wuxp
 * @since 2026-12-21
 */
@FunctionalInterface
@NullMarked
public interface AttemptOwnerLookup {

    /**
     * 查询首次领取时确定的身份。归属矛盾报告 STATE_CONFLICT，存储不可用报告 UNAVAILABLE。
     *
     * @param attemptId 本次或历史尝试标识
     * @return 原始归属，尝试或所属工作、运行不存在时为 null
     */
    @Nullable AttemptOwner findAttemptOwner(String attemptId);
}
