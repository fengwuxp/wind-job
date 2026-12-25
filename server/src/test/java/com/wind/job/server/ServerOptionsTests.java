package com.wind.job.server;

import com.wind.job.core.protocol.WindTransportAuthenticator;
import com.wind.job.server.observability.HttpWebhookAlertNotifier;
import com.wind.job.server.service.SchedulerSettings;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证服务端环境变量解析边界与内置共享 Bearer Token 传输鉴权行为。
 */
class ServerOptionsTests {

    @Test
    void testFromEnvironmentDefaultsAndCustomSettings() {
        ServerOptions defaults = ServerOptions.fromEnvironment(Map.of());
        assertNull(defaults.host());
        assertEquals(8080, defaults.port());
        assertEquals(ServerOptions.DEFAULT_JDBC_URL, defaults.jdbcUrl());
        assertEquals(SchedulerSettings.DEFAULT_HISTORY_RETENTION, defaults.settings().historyRetention());
        assertTrue(defaults.authenticator().verify(Map.of()));

        Map<String, String> env = Map.of(
                "WIND_JOB_HOST", " 127.0.0.1 ",
                "WIND_JOB_PORT", "18080",
                "WIND_JOB_JDBC_URL", "jdbc:mysql://mysql:3306/wind_job",
                "WIND_JOB_DB_POOL_SIZE", "24",
                "WIND_JOB_ALLOWED_ORIGIN", "https://wind-job.internal",
                "WIND_JOB_AUTH_TOKEN", "s3cr3t-token",
                "WIND_JOB_LEASE_DURATION", "PT45S",
                "WIND_JOB_HEARTBEAT_INTERVAL", "PT15S",
                "WIND_JOB_POLL_CHECK_INTERVAL", "PT2S",
                "WIND_JOB_HISTORY_RETENTION", "P14D"
        );
        ServerOptions custom = ServerOptions.fromEnvironment(env);
        assertEquals("127.0.0.1", custom.host());
        assertEquals(18080, custom.port());
        assertEquals(24, custom.maxDbPoolSize());
        assertEquals("https://wind-job.internal", custom.allowedOrigin());
        assertEquals(Duration.ofSeconds(45), custom.settings().leaseDuration());
        assertEquals(Duration.ofSeconds(15), custom.settings().heartbeatInterval());
        assertEquals(Duration.ofSeconds(2), custom.settings().pollCheckInterval());
        assertEquals(Duration.ofDays(14), custom.settings().historyRetention());

        WindTransportAuthenticator auth = custom.authenticator();
        assertFalse(auth.verify(Map.of()));
        assertFalse(auth.verify(Map.of("Authorization", "Bearer wrong")));
        Map<String, String> outbound = new HashMap<>();
        auth.apply(outbound);
        assertEquals("Bearer s3cr3t-token", outbound.get("Authorization"));
        assertTrue(auth.verify(outbound));

        Map<String, String> lowerCaseHeaders = new HashMap<>();
        lowerCaseHeaders.put("authorization", "Bearer s3cr3t-token");
        assertTrue(auth.verify(lowerCaseHeaders));

        Map<String, String> caseInsensitive = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        caseInsensitive.put("AUTHORIZATION", "Bearer s3cr3t-token");
        assertTrue(auth.verify(caseInsensitive));
    }

    @Test
    void testInvalidCredentialsNeverFallBackToAnonymousAccessOrAppearInDiagnostics() {
        for (String token : List.of("", " ", " bad", "bad\n", "bad\tvalue", "令牌", "bad\u007f")) {
            IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                    () -> ServerOptions.fromEnvironment(Map.of("WIND_JOB_AUTH_TOKEN", token)));
            assertTrue(failure.getMessage().contains("authToken"));
            assertFalse(failure.getMessage().contains("bad"));
        }
        String secret = UUID.randomUUID().toString();
        ServerOptions options = ServerOptions.fromEnvironment(Map.of(
                "WIND_JOB_AUTH_TOKEN", secret, "WIND_JOB_JDBC_PASSWORD", secret,
                "WIND_JOB_JDBC_URL", "jdbc:mysql://db/wind_job?password=" + secret));
        assertFalse(options.toString().contains(secret));
        assertFalse(options.authenticator().toString().contains(secret));
        assertTrue(options.authenticator().verify(Map.of("authorization", "bearer " + secret)));
        assertFalse(options.authenticator().verify(Map.of("Authorization", "Bearer " + secret + "X")));
    }

    @Test
    void testLongPollCheckIntervalStartsWithRetentionAndKeepsActiveWorkers() throws IOException {
        ServerOptions options = ServerOptions.fromEnvironment(Map.of(
                "WIND_JOB_PORT", "0", "WIND_JOB_JDBC_URL", "jdbc:h2:mem:" + UUID.randomUUID(),
                "WIND_JOB_POLL_CHECK_INTERVAL", "PT11S",
                "WIND_JOB_HEARTBEAT_INTERVAL", "PT6M", "WIND_JOB_LEASE_DURATION", "PT18M"));
        try (WindJobServerApplication server = WindJobServerApplication.start(options)) {
            assertTrue(server.getPort() > 0);
            assertEquals(Duration.ofMinutes(18), options.settings().workerExpiry());
        }
    }

    @Test
    void testRejectsInvalidOriginsAndOutOfRangeSchedulingSettings() {
        for (String origin : List.of("*", "null", "https://user@console", "https://console/path",
                "https://console?debug", "http://console:65536", "file:///tmp")) {
            assertThrows(IllegalArgumentException.class,
                    () -> ServerOptions.fromEnvironment(Map.of("WIND_JOB_ALLOWED_ORIGIN", origin)));
        }
        for (String key : List.of("WIND_JOB_HEARTBEAT_INTERVAL", "WIND_JOB_LEASE_DURATION",
                "WIND_JOB_POLL_CHECK_INTERVAL", "WIND_JOB_HISTORY_RETENTION")) {
            for (String value : List.of("PT-1S", "PT0.000001S", "PT9223372036854775807S")) {
                IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                        () -> ServerOptions.fromEnvironment(Map.of(key, value)));
                assertTrue(error.getMessage().contains(key), error::getMessage);
            }
        }
        for (String disabled : List.of("0", "off", "NONE", "PT0S")) {
            assertNull(ServerOptions.fromEnvironment(Map.of("WIND_JOB_HISTORY_RETENTION", disabled))
                    .settings().historyRetention());
        }
    }

    @Test
    void testFromEnvironmentDisablesRetentionAndRejectsInvalidInputs() {
        ServerOptions disabled = ServerOptions.fromEnvironment(Map.of("WIND_JOB_HISTORY_RETENTION", "none"));
        assertNull(disabled.settings().historyRetention());

        assertThrows(IllegalArgumentException.class,
                () -> ServerOptions.fromEnvironment(Map.of("WIND_JOB_PORT", "not-a-number")));
        assertThrows(IllegalArgumentException.class,
                () -> ServerOptions.fromEnvironment(Map.of("WIND_JOB_DB_POOL_SIZE", "0")));
        assertThrows(IllegalArgumentException.class,
                () -> ServerOptions.fromEnvironment(Map.of("WIND_JOB_DB_POOL_SIZE", "2147483647")));
        assertThrows(IllegalArgumentException.class,
                () -> ServerOptions.fromEnvironment(Map.of("WIND_JOB_POLL_CHECK_INTERVAL", "PT0S")));
        assertThrows(IllegalArgumentException.class,
                () -> ServerOptions.fromEnvironment(Map.of("WIND_JOB_LEASE_DURATION", "30s")));
        assertThrows(IllegalArgumentException.class,
                () -> WindTransportAuthenticator.bearerToken("   "));
        assertThrows(IllegalArgumentException.class,
                () -> WindTransportAuthenticator.bearerToken("bad\r\nheader"));
    }

    @Test
    void testAlertWebhookOptionsValidationAndCredentialRedaction() {
        String urlToken = "hook-token-" + UUID.randomUUID();
        String hmacSecret = "hmac-secret-" + UUID.randomUUID();
        String webhook = "https://hooks.internal:8443/robot/send?access_token=" + urlToken;

        ServerOptions configured = ServerOptions.fromEnvironment(Map.of(
                "WIND_JOB_ALERT_WEBHOOK_URL", " " + webhook + " ",
                "WIND_JOB_ALERT_WEBHOOK_SECRET", hmacSecret
        ));
        assertEquals(URI.create(webhook), configured.alertWebhookUrl());
        assertEquals(hmacSecret, configured.alertWebhookSecret());
        assertFalse(configured.toString().contains(urlToken));
        assertFalse(configured.toString().contains(hmacSecret));
        assertTrue(configured.toString().contains("alertWebhookEnabled=true"));

        try (HttpWebhookAlertNotifier notifier = new HttpWebhookAlertNotifier(
                configured.alertWebhookUrl(), configured.alertWebhookSecret(), JsonMapper.builder().build())) {
            String summary = notifier.toString();
            assertTrue(summary.contains("https://hooks.internal:8443"));
            assertFalse(summary.contains(urlToken));
            assertFalse(summary.contains(hmacSecret));
        }

        assertThrows(IllegalArgumentException.class, () -> ServerOptions.fromEnvironment(
                Map.of("WIND_JOB_ALERT_WEBHOOK_SECRET", hmacSecret)));
        for (String invalidUrl : List.of("", " ", "ftp://hooks.internal/alert", "https://user:pass@hooks.internal/a",
                "https://hooks.internal/a#frag", "http://hooks.internal:0/a", "http://hooks.internal:65536/a",
                "://broken")) {
            assertThrows(IllegalArgumentException.class, () -> ServerOptions.fromEnvironment(
                    Map.of("WIND_JOB_ALERT_WEBHOOK_URL", invalidUrl)));
        }
            for (String invalidSecret : List.of("", " ", " leading", "trailing ", "bad\nline", "bad\rline", "bad\u0007")) {
            IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                    () -> ServerOptions.fromEnvironment(Map.of(
                            "WIND_JOB_ALERT_WEBHOOK_URL", "https://hooks.internal/alert",
                            "WIND_JOB_ALERT_WEBHOOK_SECRET", invalidSecret)));
            assertFalse(failure.getMessage().contains("bad"));
        }
    }

    @Test
    void testConsoleUsersAndTraceUrlTemplateValidationAndRedaction() {
        String consolePass = "console-pass-" + UUID.randomUUID();
        ServerOptions configured = ServerOptions.fromEnvironment(Map.of(
                "WIND_JOB_CONSOLE_USERS", " wuxp:" + consolePass + " , oncall:ops:pass#2 ",
                "WIND_JOB_TRACE_URL_TEMPLATE", " https://skywalking.internal/trace/{traceId} "
        ));
        assertEquals(Map.of("wuxp", consolePass, "oncall", "ops:pass#2"), configured.consoleUsers());
        assertEquals("https://skywalking.internal/trace/{traceId}", configured.traceUrlTemplate());
        assertFalse(configured.toString().contains(consolePass));
        assertFalse(configured.toString().contains("wuxp"));
        assertTrue(configured.toString().contains("consoleUsersCount=2"));
        assertTrue(configured.toString().contains("traceUrlConfigured=true"));

        for (String invalidUsers : List.of("", " ", "wuxp", ":secret", "wuxp:", "wuxp: ", "a:1,a:2", "a:bad\npass")) {
            assertThrows(IllegalArgumentException.class,
                    () -> ServerOptions.fromEnvironment(Map.of("WIND_JOB_CONSOLE_USERS", invalidUsers)), invalidUsers);
        }
        for (String invalidTemplate : List.of("", " ", "ftp://trace/{traceId}", "https://trace.internal/no-placeholder",
                "javascript:alert('{traceId}')", "https://trace.internal/{traceId} bad")) {
            assertThrows(IllegalArgumentException.class,
                    () -> ServerOptions.fromEnvironment(Map.of("WIND_JOB_TRACE_URL_TEMPLATE", invalidTemplate)),
                    invalidTemplate);
        }
    }
}
