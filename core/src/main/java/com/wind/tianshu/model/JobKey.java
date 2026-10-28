package com.wind.tianshu.model;

import org.jspecify.annotations.NullMarked;

/**
 * 任务定义的稳定身份；名称改变应作为新定义处理。
 *
 * @param application 业务应用作用域，不能以 K8s namespace 代替认证作用域
 * @param name 应用内稳定任务名
 *
 * @author wuxp
 * @since 2026-10-13
 */
@NullMarked
public record JobKey(String application, String name) {
}
