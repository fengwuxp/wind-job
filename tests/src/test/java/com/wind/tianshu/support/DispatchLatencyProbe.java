package com.wind.tianshu.support;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.client.http.HttpSchedulerClient;
import com.wind.tianshu.enums.ExecutionAttemptState;
import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.JobWorkItemState;
import com.wind.tianshu.enums.MisfirePolicy;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.enums.RunTriggerType;
import com.wind.tianshu.jdbc.JdbcSchedulerStore;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobContext;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.model.JobSchedule;
import com.wind.tianshu.model.JobSpec;
import com.wind.tianshu.model.Sharding;
import com.wind.tianshu.model.WorkerStatus;
import com.wind.tianshu.server.bootstrap.WindJobServerHost;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.SchedulerClient;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ExecutionAssignment;
import com.wind.tianshu.spi.model.LeaseRenewal;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import com.wind.tianshu.spi.model.ShardExecutionAssignment;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import tools.jackson.databind.json.JsonMapper;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

/**
 * 显式执行的调度延迟观察：正式共享H2内存Store、正式Host和真实HTTP Worker，不进入普通JUnit回归。
 * Worker采用Starter默认轮询／续租时序，容量和逻辑片数均为1；记录公开通信边界，不读取或改动私有退避状态。
 * 每次独立运行一个模式，在连续空领取至少35秒后选样；不以单次间隔推断内部上限、生产分位数或SLO。
 *
 * @author wuxp
 * @since 2026-12-04
 */
public final class DispatchLatencyProbe {

    private static final String APPLICATION = "dispatch-probe";
    private static final String HANDLER = "business";
    private static final HandlerCapability CAPABILITY = new HandlerCapability("dispatch-probe-v1", RecoveryMode.NONE);
    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration BUSINESS_WAIT = Duration.ofSeconds(45);
    private static final Duration IDLE_OBSERVATION = Duration.ofSeconds(35);

    private DispatchLatencyProbe() {
    }

    /**
     * @param args 唯一参数manual或cron；每次使用新的内存库，输出JSON事件及最终核对结果
     * @throws Exception 建库、通信、业务核对或有界等待失败；失败非零退出，不把超时当测量值
     */
    public static void main(String[] args) throws Exception {
        if (args.length != 1 || !List.of("manual", "cron").contains(args[0])) {
            throw new IllegalArgumentException("唯一参数必须为 manual 或 cron");
        }
        try (ProbeResources resources = new ProbeResources()) {
            observe(args[0], resources);
        }
        emit("closed", Map.of("mode", args[0], "resourcesExited", true));
    }

    private static void observe(String mode, ProbeResources resources) throws Exception {
        var store = resources.store;
        store.declareHandler(APPLICATION, HANDLER, CAPABILITY);
        JobKey baselineKey = createJob(store, "baseline", "baseline", null, null);
        JobKey timedKey = createJob(store, "without-worker-deadline", "must-not-execute", Duration.ofSeconds(2), null);
        URI root = URI.create("http://127.0.0.1:" + resources.host.address().getPort());
        try (HttpClient management = HttpClient.newHttpClient();
             HttpSchedulerClient client = new HttpSchedulerClient(root.resolve("/worker/v2/"), APPLICATION, REQUEST_TIMEOUT)) {
            Admission baseline = trigger(management, root, baselineKey, "baseline-request");
            Admission timed = trigger(management, root, timedKey, "deadline-request");
            await(() -> store.findRun(timed.run.runId()).state() == JobRunState.FAILED, Duration.ofSeconds(15), "无Worker的有期限运行未收尾");
            verifyNeverStarted(store, timed.run, JobWorkItemState.FAILED);
            require(store.findRun(baseline.run.runId()).state() == JobRunState.OPEN, "无整轮期限的运行应继续等待Worker");
            verifyNeverStarted(store, baseline.run, JobWorkItemState.READY);
            emit("waiting", Map.of("unboundedRun", baseline.run.runId(), "unboundedState", "OPEN",
                    "boundedRun", timed.run.runId(), "boundedState", "FAILED", "attempts", 0,
                    "observedAfterAdmissionMillis", millis(System.nanoTime() - baseline.observedNano)));

            Map<String, CompletableFuture<HandlerStart>> starts = Map.of("baseline", new CompletableFuture<>(), "measured", new CompletableFuture<>());
            RecordingClient recording = new RecordingClient(client);
            HandlerBinding<String> binding = new HandlerBinding<>(HANDLER, CAPABILITY, value -> value, (value, execution) -> {
                HandlerStart start = new HandlerStart(execution.context(), System.nanoTime(), Instant.now());
                CompletableFuture<HandlerStart> result = starts.get(value);
                require(result != null, "不应执行无Worker时已经到期的任务或未知业务输入");
                resources.business.update("INSERT INTO business_invocation(run_id,attempt_id,business_input) VALUES(?,?,?)",
                        start.context.runId(), start.context.attemptId(), value);
                require(resources.business.update("UPDATE business_record SET processed_count=processed_count+1 WHERE business_input=?", value) == 1,
                        "业务输入必须匹配真实待处理记录");
                require(result.complete(start), "同一业务输入不应重复调用Handler");
                emit("handler", Map.of("input", value, "runId", start.context.runId(), "attemptId", start.context.attemptId(),
                        "startedAt", start.startedAt.toString(), "startedNano", start.startedNano));
            });
            WindJobWorker worker = new WindJobWorker(recording, APPLICATION, client.workerId(), List.of(binding), 1,
                    Duration.ofSeconds(1), Duration.ofSeconds(5), Duration.ofSeconds(1), Duration.ofSeconds(10));
            try {
                long workerStarted = System.nanoTime();
                worker.start();
                HandlerStart baselineStart = starts.get("baseline").get(BUSINESS_WAIT.toSeconds(), TimeUnit.SECONDS);
                await(() -> store.findRun(baseline.run.runId()).state() == JobRunState.SUCCEEDED, BUSINESS_WAIT, "基准任务未完成回报");
                emit("baseline", Map.of("runId", baseline.run.runId(),
                        "workerStartToHandlerMillis", millis(baselineStart.startedNano - workerStarted)));

                ClaimSample idle = recording.observedIdle.get(120, TimeUnit.SECONDS);
                emit("idle-selected", Map.of("claimSequence", idle.sequence, "emptyCompletionToNextStartMillis", millis(idle.emptyGapNano),
                        "claimRoundTripMillis", millis(idle.receivedNano - idle.sentNano),
                        "continuousIdleMillis", millis(idle.continuousIdleNano), "consecutiveEmptyClaims", idle.consecutiveEmptyClaims));
                Admission measured;
                if (mode.equals("manual")) {
                    JobKey key = createJob(store, "measured-manual", "measured", null, null);
                    measured = trigger(management, root, key, "measured-request");
                } else {
                    measured = awaitCronAdmission(store);
                }
                HandlerStart measuredStart = starts.get("measured").get(BUSINESS_WAIT.toSeconds(), TimeUnit.SECONDS);
                await(() -> store.findRun(measured.run.runId()).state() == JobRunState.SUCCEEDED, BUSINESS_WAIT, "测量任务未完成回报");
                worker.shutdown(Duration.ofSeconds(10));
                require(worker.awaitTermination(Duration.ofSeconds(15)), "核对最终事实前Worker必须实际退出");
                verifyCompleted(resources, baseline.run, baselineStart, "baseline");
                verifyCompleted(resources, measured.run, measuredStart, "measured");
                verifyNeverStarted(store, timed.run, JobWorkItemState.FAILED);
                require(resources.business.queryForObject("SELECT COUNT(*) FROM business_invocation", Integer.class) == 2, "应仅有两次业务调用");
                require(store.queryOpenRuns(null, 10).isEmpty(), "实验不能遗留开放运行");
                require(store.queryRuns(measured.run.jobKey(), null, 10).size() == 1, "测量任务应只受理一轮");
                require(recording.failedClaimCount.get() == 0, "领取失败会改变观察时序，本次运行不能作为正常空闲延迟样本");
                summary(mode, resources, baseline, baselineStart, workerStarted, measured, measuredStart, idle);
            } finally {
                worker.shutdown(Duration.ofSeconds(10));
                require(worker.awaitTermination(Duration.ofSeconds(15)), "关闭Client与Host前Worker必须实际退出");
            }
        }
    }

    private static JobKey createJob(JdbcSchedulerStore store, String name, String input, Duration runTimeout, JobSchedule schedule) {
        JobKey key = new JobKey(APPLICATION, name);
        ExecutionPolicy policy = new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO, Duration.ofMinutes(1), runTimeout);
        store.createJob(key, new JobSpec(HANDLER, input, policy, new Sharding(1, Map.of()), schedule), JobDefinitionState.ENABLED);
        return key;
    }

    private static Admission trigger(HttpClient client, URI root, JobKey key, String requestId) throws Exception {
        byte[] body = MAPPER.writeValueAsBytes(MAPPER.createObjectNode().put("requestId", requestId).putNull("parameters"));
        HttpRequest request = HttpRequest.newBuilder(root.resolve("/management/v1/applications/" + APPLICATION + "/jobs/" + key.name() + "/runs"))
                .timeout(REQUEST_TIMEOUT).header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
        long submitted = System.nanoTime();
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        long observed = System.nanoTime();
        require(response.statusCode() == 202, "受理HTTP失败: " + response.statusCode() + " " + response.body());
        JobRun run = MAPPER.treeToValue(MAPPER.readTree(response.body()).required("result"), JobRun.class);
        require(run.jobKey().equals(key), "受理结果必须属于原任务");
        require(run.trigger() == RunTriggerType.MANUAL, "手动受理来源必须保持");
        emit("admission", Map.of("runId", run.runId(), "trigger", run.trigger().name(), "scheduledAt", run.scheduledAt().toString(),
                "acceptedAt", run.acceptedAt().toString(), "apiRoundTripMillis", millis(observed - submitted)));
        return new Admission(run, submitted, observed);
    }

    private static Admission awaitCronAdmission(JdbcSchedulerStore store) throws Exception {
        long configured = System.nanoTime();
        JobKey key = createJob(store, "measured-cron", "measured", null, new JobSchedule("* * * * * *", "UTC", MisfirePolicy.FIRE_ONCE));
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (true) {
            List<JobRun> runs = store.queryRuns(key, null, 10);
            if (!runs.isEmpty()) {
                long observed = System.nanoTime();
                require(runs.size() == 1, "暂停前应只有一个周期运行");
                JobRun run = runs.getFirst();
                require(run.trigger() != RunTriggerType.MANUAL && run.trigger() != RunTriggerType.RERUN, "必须由正式计划扫描受理");
                store.changeJobState(key, store.findJob(key).version(), JobDefinitionState.PAUSED);
                emit("admission", Map.of("runId", run.runId(), "trigger", run.trigger().name(), "scheduledAt", run.scheduledAt().toString(),
                        "acceptedAt", run.acceptedAt().toString(), "configurationToObservedAdmissionMillis", millis(observed - configured)));
                return new Admission(run, configured, observed);
            }
            require(System.nanoTime() < deadline, "Cron扫描未在观察预算内受理");
            TimeUnit.MILLISECONDS.sleep(20);
        }
    }

    private static void verifyNeverStarted(JdbcSchedulerStore store, JobRun run, JobWorkItemState state) {
        var works = store.queryWorkItems(run.runId(), null, 10);
        require(works.size() == 1, "运行必须保留完整单片");
        require(works.getFirst().state() == state, "等待或截止后的片状态不符合预期");
        require(works.getFirst().currentAttemptId() == null, "未执行工作不应有当前尝试");
        require(store.queryAttempts(works.getFirst().workItemId(), 0, 10).isEmpty(), "未启动Worker不应产生执行尝试");
    }

    private static void verifyCompleted(ProbeResources resources, JobRun accepted, HandlerStart started, String input) {
        var store = resources.store;
        JobRun current = store.findRun(accepted.runId());
        require(current.state() == JobRunState.SUCCEEDED, "业务运行必须已收尾成功");
        require(current.parameters().equals(input), "本轮冻结输入必须保持");
        var works = store.queryWorkItems(current.runId(), null, 10);
        require(works.size() == 1, "业务运行必须只有一个逻辑片");
        var work = works.getFirst();
        require(work.state() == JobWorkItemState.SUCCEEDED && !work.unresolvedExecution(), "片成功且没有未知风险");
        require(work.workItemId().equals(started.context.shardRunId()), "Handler必须执行原分片");
        require(current.runId().equals(started.context.runId()), "Handler必须执行原运行");
        var attempts = store.queryAttempts(work.workItemId(), 0, 10);
        require(attempts.size() == 1 && attempts.getFirst().state() == ExecutionAttemptState.SUCCEEDED, "每轮只应有一次成功尝试");
        require(attempts.getFirst().attemptId().equals(started.context.attemptId()), "持久尝试必须匹配实际业务调用");
        require(resources.business.queryForObject("SELECT COUNT(*) FROM business_invocation WHERE run_id=?", Integer.class, current.runId()) == 1,
                "业务调用表必须显示本轮只被调用一次");
        require(resources.business.queryForObject("SELECT processed_count FROM business_record WHERE business_input=?", Integer.class, input) == 1,
                "本轮业务效果应只完成一次");
    }

    private static void summary(String mode, ProbeResources resources, Admission baseline, HandlerStart baselineStart, long workerStarted,
                                Admission measured, HandlerStart started, ClaimSample idle) {
        var attempt = resources.store.findAttempt(started.context.attemptId());
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("mode", mode);
        values.put("baselineRunId", baseline.run.runId());
        values.put("workerStartToBaselineHandlerMillis", millis(baselineStart.startedNano - workerStarted));
        values.put("selectedEmptyGapMillis", millis(idle.emptyGapNano));
        values.put("selectedContinuousIdleMillis", millis(idle.continuousIdleNano));
        values.put("selectedConsecutiveEmptyClaims", idle.consecutiveEmptyClaims);
        values.put("selectedClaimRoundTripMillis", millis(idle.receivedNano - idle.sentNano));
        values.put("idleObservedToSubmissionMillis", millis(measured.submittedNano - idle.receivedNano));
        values.put("runId", measured.run.runId());
        values.put("attemptId", started.context.attemptId());
        values.put("scheduledAt", measured.run.scheduledAt().toString());
        values.put("acceptedAt", measured.run.acceptedAt().toString());
        values.put("claimedAt", attempt.claimedAt().toString());
        values.put("handlerStartedAt", started.startedAt.toString());
        values.put("observedAdmissionToHandlerMillis", millis(started.startedNano - measured.observedNano));
        values.put("storeAcceptedToClaimedMillis", Duration.between(measured.run.acceptedAt(), attempt.claimedAt()).toMillis());
        if (mode.equals("manual")) {
            values.put("apiSubmitToResponseMillis", millis(measured.observedNano - measured.submittedNano));
            values.put("apiSubmitToHandlerMillis", millis(started.startedNano - measured.submittedNano));
        } else {
            values.put("storeScheduledToAcceptedMillis", Duration.between(measured.run.scheduledAt(), measured.run.acceptedAt()).toMillis());
        }
        values.put("nanoMetricBoundary", "同进程单调时钟；观测受理时刻晚于实际受理，差值允许为负");
        values.put("wallMetricBoundary", "存储时间差依赖同一H2数据库时钟；handlerStartedAt仅为辅助显示");
        values.put("verifiedBusinessCalls", 2);
        values.put("verifiedTimedOutAttempts", 0);
        values.put("verifiedClaimFailures", 0);
        values.put("scope", "单次本机现状样本，不是生产SLO或延迟分位数");
        emit("verified", values);
    }

    private static void await(BooleanSupplier condition, Duration timeout, String message) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            require(System.nanoTime() < deadline, message);
            TimeUnit.MILLISECONDS.sleep(20);
        }
    }

    private static long millis(long nanos) {
        return TimeUnit.NANOSECONDS.toMillis(nanos);
    }

    private static synchronized void emit(String kind, Map<String, ?> values) {
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("event", kind);
        event.putAll(values);
        System.out.println("TIANSHU_DISPATCH " + MAPPER.writeValueAsString(event));
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }

    private record Admission(JobRun run, long submittedNano, long observedNano) {
    }

    private record HandlerStart(JobContext context, long startedNano, Instant startedAt) {
    }

    private record ClaimSample(long sequence, long sentNano, long receivedNano, long emptyGapNano,
                               long continuousIdleNano, long consecutiveEmptyClaims) {
    }

    /** 仅观察公开请求及真实返回，不改变HTTP调用、结果或Worker计时。 */
    private static final class RecordingClient implements SchedulerClient {
        private final SchedulerClient delegate;
        private final CompletableFuture<ClaimSample> observedIdle = new CompletableFuture<>();
        private final AtomicInteger failedClaimCount = new AtomicInteger();
        private long sequence;
        private long previousEmptyCompleted;
        private long continuousIdleStarted;
        private long consecutiveEmptyClaims;
        private boolean previousEmpty;

        private RecordingClient(SchedulerClient delegate) {
            this.delegate = delegate;
        }

        @Override
        public List<ShardExecutionAssignment> claimShards(ClaimWorkRequest request) {
            long sent = System.nanoTime();
            List<ShardExecutionAssignment> result;
            try {
                result = delegate.claimShards(request);
            } catch (RuntimeException failure) {
                failedClaimCount.incrementAndGet();
                previousEmpty = false;
                consecutiveEmptyClaims = 0;
                emit("claim-failed", Map.of("requestId", request.requestId(), "roundTripMillis", millis(System.nanoTime() - sent),
                        "errorType", failure.getClass().getName()));
                observedIdle.completeExceptionally(failure);
                throw failure;
            }
            long received = System.nanoTime();
            long gap = 0;
            long continuousIdle = 0;
            if (result.isEmpty()) {
                if (previousEmpty) {
                    gap = sent - previousEmptyCompleted;
                } else {
                    continuousIdleStarted = received;
                }
                consecutiveEmptyClaims++;
                continuousIdle = received - continuousIdleStarted;
            } else {
                consecutiveEmptyClaims = 0;
            }
            ClaimSample sample = new ClaimSample(++sequence, sent, received, gap, continuousIdle, consecutiveEmptyClaims);
            emit("claim", Map.of("sequence", sequence, "requestId", request.requestId(), "assignments", result.size(),
                    "sentNano", sent, "receivedNano", received, "roundTripMillis", millis(received - sent),
                    "emptyCompletionToNextStartMillis", millis(gap), "continuousIdleMillis", millis(continuousIdle),
                    "consecutiveEmptyClaims", consecutiveEmptyClaims));
            previousEmpty = result.isEmpty();
            previousEmptyCompleted = received;
            if (consecutiveEmptyClaims >= 2 && continuousIdle >= IDLE_OBSERVATION.toNanos()) {
                observedIdle.complete(sample);
            }
            return result;
        }

        @Override
        public void declareHandler(String application, String handlerKey, HandlerCapability capability) {
            delegate.declareHandler(application, handlerKey, capability);
        }

        @Override
        public void reportWorkerStatus(WorkerStatus status) {
            delegate.reportWorkerStatus(status);
        }

        @Override
        public List<ExecutionAssignment> claim(ClaimWorkRequest request) {
            return delegate.claim(request);
        }

        @Override
        public LeaseRenewal startAttempt(String attemptId, String workerId, String startRequestId) {
            return delegate.startAttempt(attemptId, workerId, startRequestId);
        }

        @Override
        public void releaseNotStarted(String attemptId, String workerId, String releaseRequestId, String reason) {
            delegate.releaseNotStarted(attemptId, workerId, releaseRequestId, reason);
        }

        @Override
        public LeaseRenewal renew(String attemptId, String workerId) {
            return delegate.renew(attemptId, workerId);
        }

        @Override
        public void report(ReportExecutionRequest request) {
            delegate.report(request);
        }
    }

    /** 单次实验独占内存库；Host真实退出后才释放借入Store及keeper。 */
    private static final class ProbeResources implements AutoCloseable {
        private final Connection keeper;
        private final JdbcSchedulerStore store;
        private final WindJobServerHost host;
        private final JdbcTemplate business;

        private ProbeResources() throws Exception {
            String url = "jdbc:h2:mem:dispatch_" + UUID.randomUUID() + ";MODE=MySQL;LOCK_TIMEOUT=5000";
            keeper = DriverManager.getConnection(url, "sa", "");
            JdbcSchedulerStore opened = null;
            try {
                ScriptUtils.executeSqlScript(keeper, new ClassPathResource("com/wind/tianshu/jdbc/shared-schema.sql"));
                DriverManagerDataSource source = new DriverManagerDataSource(url, "sa", "");
                business = new JdbcTemplate(source);
                business.execute("CREATE TABLE business_record(business_input VARCHAR(64) PRIMARY KEY,processed_count INT NOT NULL)");
                business.execute("CREATE TABLE business_invocation(run_id VARCHAR(256),attempt_id VARCHAR(256),business_input VARCHAR(64))");
                business.update("INSERT INTO business_record(business_input,processed_count) VALUES('baseline',0),('measured',0)");
                opened = JdbcSchedulerStore.open(source, MAPPER, new SpringCronScheduleCalculator());
                host = WindJobServerHost.start(opened, new InetSocketAddress("127.0.0.1", 0), 4, Duration.ofSeconds(10));
                store = opened;
            } catch (Exception | Error failure) {
                if (opened != null) {
                    opened.close();
                }
                keeper.close();
                throw failure;
            }
        }

        @Override
        public void close() throws Exception {
            host.close();
            store.close();
            keeper.close();
        }
    }
}
