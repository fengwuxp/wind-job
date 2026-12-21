package com.wind.tianshu.support;

import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.model.ExecutionAttempt;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobDefinition;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobWorkItem;
import com.wind.tianshu.model.Shard;
import com.wind.tianshu.model.Sharding;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * 固定 schema 1/2 的历史数据夹具；仅为迁移和精确时间查询提供旧文件，不实现调度规则。
 *
 * @author wuxp
 * @since 2026-11-06
 */
public final class LegacyEmbeddedDatabase implements AutoCloseable {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final ExecutionPolicy POLICY = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), null);
    private static final HandlerCapability CAPABILITY = new HandlerCapability("legacy-v1", RecoveryMode.NONE);
    private final Connection connection;
    private final JdbcTemplate jdbc;
    private final int schemaVersion;
    private final Set<JobKey> jobs = new HashSet<>();

    /** @param directory 测试专用新目录；使用冻结旧DDL，不从当前生产schema反推旧数据。 */
    public LegacyEmbeddedDatabase(Path directory) throws Exception {
        this(directory, 1);
    }

    /** @param schemaVersion 冻结旧 DDL 的版本，仅支持 1 或 2。 */
    public LegacyEmbeddedDatabase(Path directory, int schemaVersion) throws Exception {
        if (schemaVersion != 1 && schemaVersion != 2) {
            throw new IllegalArgumentException("旧夹具只支持 schema 1/2");
        }
        this.schemaVersion = schemaVersion;
        Files.createDirectory(directory);
        Files.createFile(directory.resolve("scheduler.lock"));
        connection = DriverManager.getConnection("jdbc:h2:file:" + directory.resolve("scheduler") + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE", "sa", "");
        jdbc = new JdbcTemplate(new SingleConnectionDataSource(connection, true));
        ScriptUtils.executeSqlScript(connection, new ClassPathResource("embedded-schema-v" + schemaVersion + ".sql"));
    }

    /** @return 仅供测试准备坏旧数据或未知版本，不用于被测操作的实现。 */
    public JdbcTemplate jdbc() {
        return jdbc;
    }

    /** 写入已知旧快照、对应关系事实和原触发回执，返回用于迁移前后比较的历史事实。 */
    public RunSnapshot addRun(JobKey key, String runId, Instant acceptedAt, JobRunState state) {
        JobDefinition definition = new JobDefinition(key, "scan", "old-input", POLICY, JobDefinitionState.ENABLED, 1,
                new Sharding(1, Map.of()), CAPABILITY, null);
        if (jobs.add(key)) {
            jdbc.update("INSERT INTO t_tianshu_job(application,job_name,state,version,snapshot) VALUES(?,?,?,?,?)",
                    identity(key.application()), identity(key.name()), definition.state().name(), 1L, MAPPER.writeValueAsString(definition));
            jdbc.update("MERGE INTO t_tianshu_handler KEY(application,handler_key) VALUES(?,?,?)", identity(key.application()), identity("scan"), MAPPER.writeValueAsString(CAPABILITY));
        }
        JobRun run = new JobRun(runId, key, 1, "scan", "old-input", POLICY, "trigger-" + runId, acceptedAt, acceptedAt,
                state, null, 3, new Sharding(1, Map.of()), CAPABILITY);
        JobWorkItemState workState = JobWorkItemState.valueOf(state.name());
        boolean unknown = state == JobRunState.UNKNOWN;
        JobWorkItem work = new JobWorkItem("work-" + runId, runId, "0", "old-input", workState, null, unknown, acceptedAt, 3, new Shard(0, 1, null));
        ExecutionAttemptState attemptState = unknown ? ExecutionAttemptState.UNCONFIRMED : ExecutionAttemptState.valueOf(state.name());
        ExecutionAttempt attempt = new ExecutionAttempt("attempt-" + runId, work.workItemId(), 1, "old-worker", attemptState,
                acceptedAt, acceptedAt.plusSeconds(10), acceptedAt.plusSeconds(60), acceptedAt.plusSeconds(1), "旧结果", "old-start");
        ObjectNode snapshot = (ObjectNode) MAPPER.valueToTree(run);
        snapshot.remove("sourceRunId");
        if (schemaVersion == 1) {
            jdbc.update("INSERT INTO t_tianshu_run(run_id,application,job_name,state,version,sharded,snapshot) VALUES(?,?,?,?,?,?,?)",
                    identity(runId), identity(key.application()), identity(key.name()), state.name(), run.version(), true, MAPPER.writeValueAsString(snapshot));
        } else {
            jdbc.update("INSERT INTO t_tianshu_run(run_id,application,job_name,state,version,sharded,snapshot,accepted_second,accepted_nano) VALUES(?,?,?,?,?,?,?,?,?)",
                    identity(runId), identity(key.application()), identity(key.name()), state.name(), run.version(), true,
                    MAPPER.writeValueAsString(snapshot), acceptedAt.getEpochSecond(), acceptedAt.getNano());
        }
        jdbc.update("INSERT INTO t_tianshu_work VALUES(?,?,?,?,?,?,?,?,?,?,?)", identity(work.workItemId()), identity(runId), identity("0"), 0,
                workState.name(), 3L, null, unknown, acceptedAt.getEpochSecond(), acceptedAt.getNano(), MAPPER.writeValueAsString(work));
        jdbc.update("INSERT INTO t_tianshu_attempt VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)", identity(attempt.attemptId()), identity(work.workItemId()), 1,
                identity("old-worker"), attemptState.name(), attempt.leaseExpiresAt().getEpochSecond(), attempt.leaseExpiresAt().getNano(),
                attempt.deadlineAt().getEpochSecond(), attempt.deadlineAt().getNano(), attempt.finishedAt().getEpochSecond(), attempt.finishedAt().getNano(),
                identity("old-start"), MAPPER.writeValueAsString(attempt.detail()), MAPPER.writeValueAsString(attempt));
        String requestKey = key(key.application(), key.name(), run.triggerId());
        jdbc.update("INSERT INTO t_tianshu_request VALUES(?,?,?,?,?)", "trigger", identity(requestKey), identity(""), 0L, MAPPER.writeValueAsString(runId));
        var receipt = MAPPER.createObjectNode().put("expectedVersion", 1).put("scheduledAt", acceptedAt.toString()).putNull("parameters");
        jdbc.update("INSERT INTO t_tianshu_request VALUES(?,?,?,?,?)", "shard_trigger", identity(requestKey), identity(""), 0L, MAPPER.writeValueAsString(receipt));
        return new RunSnapshot(definition, run, work, attempt);
    }

    /** 原schema使用无损Java UTF-16标识；测试固定旧格式而不调用当前生产映射。 */
    public static byte[] identity(String value) {
        byte[] result = new byte[value.length() * 2];
        for (int index = 0; index < value.length(); index++) {
            result[index * 2] = (byte) (value.charAt(index) >>> 8);
            result[index * 2 + 1] = (byte) value.charAt(index);
        }
        return result;
    }

    private static String key(String... parts) {
        StringBuilder result = new StringBuilder();
        for (String part : parts) {
            result.append(part.length()).append(':').append(part);
        }
        return result.toString();
    }

    /** 同版历史快照，仅供公开查询及原请求重放断言。 */
    public record RunSnapshot(JobDefinition definition, JobRun run, JobWorkItem work, ExecutionAttempt attempt) {
    }

    @Override
    public void close() throws Exception {
        connection.close();
    }
}
