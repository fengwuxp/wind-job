package com.wind.tianshu.tests;

import com.wind.tianshu.core.client.WindJobView;
import com.wind.tianshu.core.definition.WindJobDefinition;
import com.wind.tianshu.core.definition.WindJobTrigger;
import com.wind.tianshu.core.enums.JobRunStatus;
import com.wind.tianshu.core.enums.RerunScope;
import com.wind.tianshu.core.exception.WindJobException;
import com.wind.tianshu.client.HttpWindJobClient;
import com.wind.tianshu.client.WindJobWorker;
import com.wind.tianshu.core.protocol.WindProtocolException;
import com.wind.tianshu.core.protocol.WindTransportAuthenticator;
import com.wind.tianshu.core.protocol.WorkerRegisterRequest;
import com.wind.tianshu.core.protocol.enums.ProtocolErrorCode;
import com.wind.tianshu.tests.TestCluster.Handler;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static com.wind.tianshu.tests.TestCluster.API;
import static com.wind.tianshu.tests.TestCluster.APP;
import static com.wind.tianshu.tests.TestCluster.WORKER;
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
        String worker = "🛰".repeat(512);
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
            String appPath = "/tianshu/api/v1/apps/" + app;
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
}
