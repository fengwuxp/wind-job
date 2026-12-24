package com.wind.tianshu.core.protocol;

import com.wind.tianshu.core.definition.WindJobDefinition;
import org.jspecify.annotations.NullMarked;

/**
 * Worker 启动注册时随节点能力一并提交的代码声明式作业注册项（仅 {@code WindJob} 生成，纯 {@code WindJobHandler} 不产生此项）。
 *
 * @param definition 代码声明的完整作业调度规格定义
 * @param overwrite  服务端已存在同名作业时是否以代码定义覆盖既有配置
 */
@NullMarked
public record JobRegistration(WindJobDefinition definition, boolean overwrite) {

    public JobRegistration {
        ProtocolPreconditions.requirePresent(definition, "definition");
    }
}
