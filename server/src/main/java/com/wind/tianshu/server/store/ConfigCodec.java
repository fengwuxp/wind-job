package com.wind.tianshu.server.store;

import com.wind.tianshu.server.domain.JobConfig;
import org.jspecify.annotations.NullMarked;
import tools.jackson.databind.json.JsonMapper;

/**
 * 任务配置与 JSON 文本之间的转换。配置整体存为一列，查询不依赖配置内的字段。
 *
 * @author wuxp
 * @since 2026-12-23
 */
@NullMarked
public final class ConfigCodec {

    private final JsonMapper mapper;

    public ConfigCodec(JsonMapper mapper) {
        this.mapper = mapper;
    }

    String write(JobConfig config) {
        return mapper.writeValueAsString(config);
    }

    JobConfig read(String json) {
        return mapper.readValue(json, JobConfig.class);
    }
}
