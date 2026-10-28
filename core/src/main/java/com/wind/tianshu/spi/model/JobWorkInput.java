package com.wind.tianshu.spi.model;

import org.jspecify.annotations.NullMarked;

/**
 * 已确定工作集合中的一份业务输入，不包含运行状态或执行授权。
 *
 * @param workKey 运行内稳定且唯一的工作名称
 * @param parameters Worker 解码后交给 Handler 的完整输入
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record JobWorkInput(String workKey, String parameters) {
}
