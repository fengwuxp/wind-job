package com.wind.job.core.protocol;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.Set;

/**
 * 登记当前进程在指定命名空间与应用下的处理能力，并同步允许在当前环境注册的代码任务。
 *
 * @param namespace 所属逻辑环境命名空间（缺省为 {@code default}）
 * @param appCode   所属应用编码
 * @param workerId  进程身份，重启后应更换
 * @param handlers  所有可执行的处理器名，含纯处理器
 * @param capacity  最大并发分片数，至少为 1
 * @param jobs      本批代码任务注册项，空列表表示仅登记处理器能力
 */
@NullMarked
public record WorkerRegisterRequest(String namespace, String appCode, String workerId, Set<String> handlers,
                                    int capacity, List<JobRegistration> jobs) {

    public WorkerRegisterRequest(@Nullable String namespace, String appCode, String workerId, Set<String> handlers,
                                 int capacity, @Nullable List<JobRegistration> jobs) {
        String normalizedNs = ProtocolPreconditions.normalizeNamespace(namespace);
        ProtocolPreconditions.requireWorkerIdentity(appCode, workerId);
        if (capacity < 1 || handlers == null || handlers.isEmpty()) {
            throw new IllegalArgumentException("Worker 必须有处理器和正数并发容量");
        }
        for (String handler : handlers) {
            ProtocolPreconditions.requireIdentifier(handler, "handlerName", 256);
        }
        this.namespace = normalizedNs;
        this.appCode = appCode;
        this.workerId = workerId;
        this.handlers = Set.copyOf(handlers);
        this.capacity = capacity;
        this.jobs = jobs == null ? List.of() : List.copyOf(jobs);
    }

    public WorkerRegisterRequest(String appCode, String workerId, Set<String> handlers, int capacity,
                                 @Nullable List<JobRegistration> jobs) {
        this(ProtocolPreconditions.DEFAULT_NAMESPACE, appCode, workerId, handlers, capacity, jobs);
    }
}
