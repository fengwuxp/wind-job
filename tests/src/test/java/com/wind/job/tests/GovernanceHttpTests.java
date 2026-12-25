package com.wind.job.tests;

import com.wind.job.core.client.WindJobView;
import com.wind.job.core.definition.WindJobDefinition;
import com.wind.job.core.definition.WindJobTrigger;
import com.wind.job.core.enums.JobRunStatus;
import com.wind.job.core.enums.RerunScope;
import com.wind.job.core.exception.WindJobException;
import com.wind.job.client.HttpWindJobClient;
import com.wind.job.client.WindJobWorker;
import com.wind.job.core.protocol.ProtocolPreconditions;
import com.wind.job.core.protocol.WindProtocolException;
import com.wind.job.core.protocol.WindTransportAuthenticator;
import com.wind.job.core.protocol.WorkerRegisterRequest;
import com.wind.job.core.protocol.enums.ProtocolErrorCode;
import com.wind.job.tests.TestCluster.Handler;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static com.wind.job.tests.TestCluster.API;
import static com.wind.job.tests.TestCluster.APP;
import static com.wind.job.tests.TestCluster.WORKER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GovernanceHttpTests {

    @Test
    void testConditionalChangesAndAcceptedManualOperationsAreAudited() throws Exception {
        try (TestCluster cluster = new TestCluster()) {
            WindJobDefinition original = WindJobDefinition.builder("account").manual().build();
            cluster.jobs.saveJob(original);
            WindJobView job = cluster.jobs.findJob("account").orElseThrow();
            WindJobDefinition revised = WindJobDefinition.builder("account").manual().name("新版").build();
            String path = API + "/jobs/account?expectedVersion=" + job.version();
            JsonNode accepted = cluster.request(cluster.url, "PUT", path, revised, 200);
            assertEquals(job.version() + 1, accepted.at("/data/version").asLong());
            JsonNode stale = cluster.request(cluster.url, "PUT", path, original, 409);
            assertFalse(stale.path("success").asBoolean());
            assertEquals("VERSION_CONFLICT", stale.path("errorCode").asString());
            assertFalse(stale.path("errorMessage").asString().isBlank());
            assertFalse(stale.path("traceId").asString().isBlank());
            assertEquals(revised, cluster.jobs.findJob("account").orElseThrow().definition());
            assertEquals(2, cluster.data("/audits").path("total").asInt());

            cluster.jobs.disableJob("account");
            assertFalse(cluster.jobs.findJob("account").orElseThrow().definition().enabled());
            cluster.jobs.enableJob("account");
            assertTrue(cluster.jobs.findJob("account").orElseThrow().definition().enabled());
            String run = cluster.jobs.triggerJob("account");
            WindJobException rejected = assertThrows(WindJobException.class, () -> cluster.jobs.deleteJob("account"));
            assertEquals("account", rejected.getJobCode());
            cluster.jobs.cancelRun(run, "放弃未开始的运行");
            assertEquals(JobRunStatus.CANCELLED, cluster.finished(run).status());
            String rerun = cluster.jobs.rerun(run, RerunScope.ALL);
            cluster.jobs.cancelRun(rerun, null);
            cluster.jobs.deleteJob("account");
            assertTrue(cluster.jobs.findJob("account").isEmpty());
            assertEquals(JobRunStatus.CANCELLED, cluster.jobs.findRun(run).orElseThrow().status());

            JsonNode page = cluster.data("/audits?page=2&size=2");
            assertEquals(2, page.path("items").size());
            assertEquals(2, page.path("page").asInt());
            assertEquals(2, page.path("size").asInt());
            Set<String> actions = new HashSet<>();
            for (JsonNode audit : cluster.data("/audits").path("items")) {
                assertEquals("account", audit.path("jobCode").asString());
                assertEquals(APP, audit.path("appCode").asString());
                assertFalse(audit.path("operator").asString().isBlank());
                actions.add(audit.path("action").asString());
            }
            assertEquals(Set.of("SAVE", "DISABLE", "ENABLE", "TRIGGER", "CANCEL", "RERUN", "DELETE"), actions);
        }
    }

    @Test
    void testAppBoundariesAndEncodedJobCode() throws Exception {
        try (TestCluster cluster = new TestCluster();
             HttpWindJobClient other = new HttpWindJobClient(cluster.url, "store")) {
            String code = "账单 / A+B";
            WindJobDefinition job = WindJobDefinition.builder(code, "bills").manual().build();
            cluster.jobs.saveJob(job);
            assertEquals(job, cluster.jobs.findJob(code).orElseThrow().definition());
            String run = cluster.jobs.triggerJob(code);
            assertTrue(other.findJob(code).isEmpty());
            assertTrue(other.findRun(run).isEmpty());
            assertThrows(WindJobException.class, () -> other.cancelRun(run, "不属于当前应用"));
            assertEquals(JobRunStatus.RUNNING, cluster.jobs.findRun(run).orElseThrow().status());
            assertEquals("UP", cluster.request(cluster.url, "GET", "/health", null, 200).path("status").asString());
        }
    }

    @Test
    void testLimitsCountCodePointsAndRejectOversizedIdentitiesBeforeInsertion() throws Exception {
        String app = "a".repeat(256);
        String code = "j".repeat(256);
        String handler = "h".repeat(256);
        String worker = "🛰".repeat(ProtocolPreconditions.MAX_WORKER_ID_LENGTH);
        String request = "📄".repeat(256);
        try (TestCluster cluster = new TestCluster(); HttpWindJobClient client = new HttpWindJobClient(cluster.url, app)) {
            WorkerRegisterRequest registration = new WorkerRegisterRequest(app, worker, Set.of(handler), 1, List.of());
            cluster.request(cluster.url, "POST", WORKER + "register", registration, 200);
            client.saveJob(WindJobDefinition.builder(code, handler).manual().build());
            String run = client.triggerJob(code, Map.of(), request);
            assertEquals(run, client.triggerJob(code, Map.of(), request));

            assertThrows(IllegalArgumentException.class,
                    () -> new WorkerRegisterRequest(app + "a", worker, Set.of(handler), 1, List.of()));
            assertThrows(IllegalArgumentException.class,
                    () -> new WorkerRegisterRequest(app, worker + "w", Set.of(handler), 1, List.of()));
            assertThrows(IllegalArgumentException.class,
                    () -> new WorkerRegisterRequest(app, worker, Set.of(handler + "h"), 1, List.of()));
            cluster.request(cluster.url, "POST", WORKER + "register",
                    Map.of("appCode", app + "a", "workerId", worker, "handlers", List.of(handler), "capacity", 1), 400);
            cluster.request(cluster.url, "POST", WORKER + "register",
                    Map.of("appCode", app, "workerId", worker + "w", "handlers", List.of(handler), "capacity", 1), 400);
            cluster.request(cluster.url, "POST", WORKER + "register",
                    Map.of("appCode", app, "workerId", worker, "handlers", List.of(handler + "h"), "capacity", 1), 400);
            cluster.request(cluster.url, "POST", API + "/jobs", Map.of("jobCode", code + "j",
                    "name", "超长作业", "handlerName", handler, "trigger", WindJobTrigger.manual()), 400);
            String appPath = "/wind-job/api/v1/apps/" + app;
            cluster.request(cluster.url, "POST", appPath + "/jobs/" + code + "/trigger",
                    Map.of("parameters", Map.of(), "requestId", request + "r"), 400);
            assertEquals(1, cluster.request(cluster.url, "GET", appPath + "/runs", null, 200).at("/data/total").asInt());
            assertEquals(0, cluster.data("/jobs").path("total").asInt());
        }
    }

    @Test
    void testAuthenticationIsCheckedBeforeBothWorkerAndManagementOperations() throws Exception {
        WindTransportAuthenticator auth = new WindTransportAuthenticator() {
            @Override
            public void apply(Map<String, String> headers) {
                headers.put("X-Test-Client", "registered");
            }

            @Override
            public boolean verify(Map<String, String> headers) {
                return "registered".equals(headers.get("x-test-client"));
            }
        };
        try (TestCluster cluster = new TestCluster(Instant::now, auth)) {
            cluster.request(cluster.url, "GET", API + "/jobs", null, 401);
            cluster.request(cluster.url, "POST", WORKER + "register",
                    new WorkerRegisterRequest(APP, "unknown", Set.of("signed"), 1, List.of()), 401);
            AtomicReference<String> seen = new AtomicReference<>();
            try (WindJobWorker rejected = cluster.worker("rejected")
                    .handler(new Handler("signed", context -> seen.set(context.getRunId()))).build()) {
                WindProtocolException failure = assertThrows(WindProtocolException.class, rejected::start);
                assertEquals(401, failure.getHttpStatus());
                assertEquals(ProtocolErrorCode.UNAUTHORIZED, failure.getProtocolErrorCode());
            }
            cluster.start(cluster.worker("accepted").authenticator(auth)
                    .handler(new Handler("signed", context -> seen.set(context.getRunId()))));
            cluster.jobs.saveJob(WindJobDefinition.builder("signed").manual().build());
            String run = cluster.jobs.triggerJob("signed");
            assertEquals(JobRunStatus.SUCCEEDED, cluster.finished(run).status());
            assertEquals(run, seen.get());
        }
    }

    @Test
    void testCrossNamespaceIsolationFuzzySearchAndOverview() throws Exception {
        try (TestCluster cluster = new TestCluster();
             HttpWindJobClient devClient = new HttpWindJobClient(cluster.url, "dev", "nobe");
             HttpWindJobClient sitClient = new HttpWindJobClient(cluster.url, "sit", "nobe")) {
            AtomicReference<String> devExecuted = new AtomicReference<>();
            AtomicReference<String> sitExecuted = new AtomicReference<>();

            cluster.start(WindJobWorker.builder(cluster.url, "nobe").namespace("dev").workerId("nobe-dev-01")
                    .heartbeatInterval(TestCluster.HEARTBEAT).pollWait(java.time.Duration.ofSeconds(1))
                    .handler(new Handler("achSettlementSync", ctx -> devExecuted.set(ctx.requireParameter("env")))));
            cluster.start(WindJobWorker.builder(cluster.url, "nobe").namespace("sit").workerId("nobe-sit-01")
                    .heartbeatInterval(TestCluster.HEARTBEAT).pollWait(java.time.Duration.ofSeconds(1))
                    .handler(new Handler("achSettlementSync", ctx -> sitExecuted.set(ctx.requireParameter("env")))));

            devClient.saveJob(WindJobDefinition.builder("achSettlementSync")
                    .name("ACH 清算批次同步").manual().parameter("env", "dev-env").build());
            devClient.saveJob(WindJobDefinition.builder("vccCardReconcile", "achSettlementSync")
                    .name("VCC 卡交易日终对账").cron("0 0 2 * * *").build().withEnabled(false));
            sitClient.saveJob(WindJobDefinition.builder("achSettlementSync")
                    .name("ACH 清算批次同步（联调）").manual().parameter("env", "sit-env").build());

            // 相同 requestId 在 dev 与 sit 命名空间内互不干扰
            String devRun = devClient.triggerJob("achSettlementSync", Map.of(), "same-req-001");
            String sitRun = sitClient.triggerJob("achSettlementSync", Map.of(), "same-req-001");
            assertFalse(devRun.equals(sitRun));

            TestCluster.await("dev 运行完成", () -> devClient.findRun(devRun).orElseThrow().status() == JobRunStatus.SUCCEEDED);
            TestCluster.await("sit 运行完成", () -> sitClient.findRun(sitRun).orElseThrow().status() == JobRunStatus.SUCCEEDED);
            assertEquals("dev-env", devExecuted.get());
            assertEquals("sit-env", sitExecuted.get());
            assertTrue(devClient.findRun(sitRun).isEmpty(), "跨命名空间禁止读取对方的 runId");

            // 校验 32 位小写十六进制 traceId、命名空间列表、态势总览以及中英文模糊搜索
            JsonNode namespaces = cluster.request(cluster.url, "GET", "/wind-job/api/v1/namespaces", null, 200).path("data");
            assertEquals(List.of("default", "dev", "sit"),
                    TestCluster.JSON.treeToValue(namespaces, List.class));

            JsonNode devOverview = cluster.request(cluster.url, "GET",
                    "/wind-job/api/v1/namespaces/dev/apps/nobe/overview", null, 200).path("data");
            assertEquals(2, devOverview.path("totalJobs").asInt());
            assertEquals(1, devOverview.path("enabledJobs").asInt());
            assertEquals(1, devOverview.path("onlineWorkers").asInt());

            JsonNode searchByChinese = cluster.request(cluster.url, "GET",
                    "/wind-job/api/v1/namespaces/dev/apps/nobe/jobs?keyword=%E5%AF%B9%E8%B4%A6&enabled=false", null, 200)
                    .path("data");
            assertEquals(1, searchByChinese.path("total").asInt());
            assertEquals("vccCardReconcile", searchByChinese.at("/items/0/definition/jobCode").asString());

            JsonNode runSearch = cluster.request(cluster.url, "GET",
                    "/wind-job/api/v1/namespaces/dev/apps/nobe/runs?keyword=%E6%B8%85%E7%AE%97", null, 200).path("data");
            assertEquals(1, runSearch.path("total").asInt());
            assertEquals("ACH 清算批次同步", runSearch.at("/items/0/jobName").asString());

            JsonNode attemptNode = cluster.request(cluster.url, "GET",
                    "/wind-job/api/v1/namespaces/dev/apps/nobe/runs/" + devRun + "/shards/0/attempts", null, 200)
                    .at("/data/items/0");
            String attemptTraceId = attemptNode.path("traceId").asString();
            assertTrue(attemptTraceId.matches("^[0-9a-f]{32}$"), "traceId 必须为 32 位小写十六进制: " + attemptTraceId);

            // 验证应用管理：自动发现保留人工编辑元数据、新建新空间应用、搜索过滤与安全退役删除门禁
            JsonNode updatedNobe = cluster.request(cluster.url, "PUT",
                    "/wind-job/api/v1/namespaces/dev/apps/nobe",
                    Map.of("appName", "Nobe 虚拟卡核心", "owner", "wuxp", "description", "虚拟卡发卡与清算任务"), 200)
                    .path("data");
            assertEquals("Nobe 虚拟卡核心", updatedNobe.path("appName").asString());
            assertEquals("wuxp", updatedNobe.path("owner").asString());
            assertEquals(2, updatedNobe.path("totalJobs").asInt());

            // Worker 再次注册不得覆盖人工已维护的应用名称与负责人
            cluster.request(cluster.url, "POST", WORKER + "register",
                    new WorkerRegisterRequest("dev", "nobe", "nobe-dev-01", Set.of("achSettlementSync"), 4, List.of()), 200);
            JsonNode refetchedNobe = cluster.request(cluster.url, "GET",
                    "/wind-job/api/v1/namespaces/dev/apps/nobe", null, 200).path("data");
            assertEquals("Nobe 虚拟卡核心", refetchedNobe.path("appName").asString());
            assertEquals("wuxp", refetchedNobe.path("owner").asString());

            // 仍存在任务或在线节点时禁止删除应用（409 CONFLICT）
            cluster.request(cluster.url, "DELETE", "/wind-job/api/v1/namespaces/dev/apps/nobe", null, 409);

            // 在全新命名空间 uat 预登记新应用并验证搜索与空应用退役删除闭环
            cluster.request(cluster.url, "POST", "/wind-job/api/v1/namespaces/uat/apps",
                    Map.of("appCode", "clearing-core", "appName", "清结算中心", "owner", "fin-team",
                            "description", "渠道清分与日终对账"), 200);
            cluster.request(cluster.url, "POST", "/wind-job/api/v1/namespaces/uat/apps",
                    Map.of("appCode", "clearing-core", "appName", "重复创建"), 409);
            assertTrue(TestCluster.JSON.treeToValue(
                    cluster.request(cluster.url, "GET", "/wind-job/api/v1/namespaces", null, 200).path("data"),
                    List.class).contains("uat"));

            JsonNode uatSummary = cluster.request(cluster.url, "GET",
                    "/wind-job/api/v1/namespaces/uat/app-summaries?keyword=%E6%B8%85%E7%BB%93%E7%AE%97", null, 200)
                    .path("data");
            assertEquals(1, uatSummary.path("total").asInt());
            assertEquals("clearing-core", uatSummary.at("/items/0/appCode").asString());
            assertEquals("fin-team", uatSummary.at("/items/0/owner").asString());

            cluster.request(cluster.url, "DELETE", "/wind-job/api/v1/namespaces/uat/apps/clearing-core", null, 200);
            assertEquals(0, cluster.request(cluster.url, "GET",
                    "/wind-job/api/v1/namespaces/uat/app-summaries", null, 200).at("/data/total").asInt());
        }
    }
}
