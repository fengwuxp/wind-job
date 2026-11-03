package com.wind.tianshu.support;

import com.wind.tianshu.enums.JobDefinitionState;
import com.wind.tianshu.enums.JobRunState;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.jdbc.EmbeddedSchedulerStore;
import com.wind.tianshu.model.ExecutionPolicy;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.model.JobKey;
import com.wind.tianshu.model.JobRun;
import com.wind.tianshu.server.WindJobServer;
import com.wind.tianshu.server.scheduling.SpringCronScheduleCalculator;
import com.wind.tianshu.spi.enums.ExecutionOutcome;
import com.wind.tianshu.spi.model.ClaimWorkRequest;
import com.wind.tianshu.spi.model.ReportExecutionRequest;
import tools.jackson.databind.json.JsonMapper;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * 显式执行的默认文件回收观察，不进入普通JUnit回归。
 * 两次50秒空闲跨越当前H2的45秒保留窗口；只观察文件，不改变同步、保留期或压缩配置。
 * 文件重用和物理截断分别观察，样本不构成稳定容量或设备持久性保证。
 *
 * @author wuxp
 * @since 2026-11-03
 */
public final class EmbeddedReclaimProbe {

    private static final JobKey KEY = new JobKey("billing", "reclaim-probe");
    private static final HandlerCapability CAPABILITY = new HandlerCapability("reclaim-v1", RecoveryMode.NONE);
    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final int RUNS_PER_STAGE = 128;

    private EmbeddedReclaimProbe() {
    }

    /**
     * @param args 唯一参数为新的实验数据库目录；已有非空目录拒绝初始化，不删除历史
     * @throws Exception 打开、验证或存储失败；结果不通过时非零退出，保留实验数据
     */
    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            throw new IllegalArgumentException("需要一个新的实验数据目录");
        }
        Path directory = Path.of(args[0]);
        Path file = directory.resolve("scheduler.mv.db");
        long started = System.nanoTime();
        List<JobRun> history = new ArrayList<>();
        List<ReportExecutionRequest> receipts = new ArrayList<>();
        try (EmbeddedSchedulerStore store = EmbeddedSchedulerStore.create(directory, MAPPER, new SpringCronScheduleCalculator())) {
            WindJobServer server = server(store);
            server.declareHandler(KEY.application(), "sample", CAPABILITY);
            server.createJob(KEY, "sample", "unchanged", new ExecutionPolicy(1, RecoveryMode.NONE, Duration.ZERO,
                    Duration.ofMinutes(1), null), JobDefinitionState.ENABLED);
            sample(file, "opened", 0, started);
            for (int stage = 1; stage <= 3; stage++) {
                long stageStarted = System.nanoTime();
                long stageBytes = Files.size(file);
                for (int offset = 0; offset < RUNS_PER_STAGE; offset++) {
                    int sequence = history.size();
                    JobRun run = server.triggerJob(KEY, "trigger-" + sequence, null);
                    var claim = new ClaimWorkRequest(KEY.application(), "probe", "claim-" + sequence,
                            Map.of("sample", CAPABILITY), 1, true);
                    var assignments = server.claimShards(claim);
                    require(assignments.size() == 1, "本轮应领取一个分片");
                    var assignment = assignments.getFirst();
                    require(assignment.context().runId().equals(run.runId()), "不得领取其它运行");
                    server.startAttempt(assignment.context().attemptId(), "probe", "start-" + sequence);
                    var report = new ReportExecutionRequest(assignment.context().attemptId(), "probe", ExecutionOutcome.SUCCEEDED, "已完成样本");
                    server.report(report);
                    JobRun finished = server.findRun(run.runId());
                    require(finished != null && finished.state() == JobRunState.SUCCEEDED, "运行应完成");
                    history.add(finished);
                    if (offset == 0) {
                        receipts.add(report);
                    }
                }
                sample(file, "written-" + stage, history.size(), started);
                System.out.println("TIANSHU_RECLAIM_STAGE stage=" + stage + " elapsedMillis=" + elapsed(stageStarted)
                        + " fileDeltaBytes=" + (Files.size(file) - stageBytes));
                verifyHistory(server, history);
                sample(file, "queried-" + stage, history.size(), started);
                if (stage < 3) {
                    for (int tick = 1; tick <= 5; tick++) {
                        TimeUnit.SECONDS.sleep(10);
                        sample(file, "idle-" + stage + "-" + tick * 10, history.size(), started);
                    }
                    sample(file, "before-read-" + stage, history.size(), started);
                    for (int read = 0; read < 32; read++) {
                        require(history.getFirst().equals(server.findRun(history.getFirst().runId())), "查询不得改写历史");
                        sample(file, "read-" + stage + "-" + (read + 1), history.size(), started);
                    }
                    sample(file, "after-read-" + stage, history.size(), started);
                }
            }
            require(store.queryOpenRuns(null, 1).isEmpty(), "不能留下开放运行");
        }
        sample(file, "closed", history.size(), started);
        try (EmbeddedSchedulerStore store = EmbeddedSchedulerStore.open(directory, MAPPER, new SpringCronScheduleCalculator())) {
            WindJobServer server = server(store);
            verifyHistory(server, history);
            for (int index = 0; index < receipts.size(); index++) {
                JobRun expected = history.get(index * RUNS_PER_STAGE);
                require(expected.equals(server.triggerJob(KEY, expected.triggerId(), null)), "原触发应返回同一运行当前事实");
                server.report(receipts.get(index));
            }
            verifyHistory(server, history);
            sample(file, "reopened", history.size(), started);
        }
        sample(file, "reclosed", history.size(), started);
        System.out.println("TIANSHU_RECLAIM_VERIFIED runs=" + history.size() + " receipts=" + receipts.size());
    }

    private static WindJobServer server(EmbeddedSchedulerStore store) {
        return new WindJobServer(store, Clock.systemDefaultZone(), Duration.ofSeconds(10));
    }

    private static void verifyHistory(WindJobServer server, List<JobRun> expected) {
        List<JobRun> actual = new ArrayList<>();
        String cursor = null;
        while (true) {
            List<JobRun> page = server.queryRuns(KEY, cursor, 37);
            if (page.isEmpty()) {
                break;
            }
            actual.addAll(page);
            require(actual.size() <= expected.size(), "分页不能重复或增加运行");
            cursor = page.getLast().runId();
        }
        require(expected.stream().sorted(Comparator.comparing(JobRun::runId)).toList().equals(actual), "历史必须完整且不变");
    }

    private static void sample(Path file, String phase, int runs, long started) throws Exception {
        System.out.println("TIANSHU_RECLAIM_FILE phase=" + phase + " runs=" + runs + " bytes=" + Files.size(file)
                + " elapsedMillis=" + elapsed(started));
        System.out.flush();
    }

    private static long elapsed(long started) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
