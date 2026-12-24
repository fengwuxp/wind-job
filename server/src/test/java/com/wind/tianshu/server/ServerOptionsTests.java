package com.wind.tianshu.server;

import com.wind.tianshu.core.protocol.WindTransportAuthenticator;
import com.wind.tianshu.server.service.SchedulerSettings;
import org.junit.jupiter.api.Test;

import java.io.IOException;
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
                "TIANSHU_HOST", " 127.0.0.1 ",
                "TIANSHU_PORT", "18080",
                "TIANSHU_JDBC_URL", "jdbc:mysql://mysql:3306/tianshu",
                "TIANSHU_DB_POOL_SIZE", "24",
                "TIANSHU_ALLOWED_ORIGIN", "https://tianshu.internal",
                "TIANSHU_AUTH_TOKEN", "s3cr3t-token",
                "TIANSHU_LEASE_DURATION", "PT45S",
                "TIANSHU_HEARTBEAT_INTERVAL", "PT15S",
                "TIANSHU_POLL_CHECK_INTERVAL", "PT2S",
                "TIANSHU_HISTORY_RETENTION", "P14D"
        );
        ServerOptions custom = ServerOptions.fromEnvironment(env);
        assertEquals("127.0.0.1", custom.host());
        assertEquals(18080, custom.port());
        assertEquals(24, custom.maxDbPoolSize());
        assertEquals("https://tianshu.internal", custom.allowedOrigin());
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
                    () -> ServerOptions.fromEnvironment(Map.of("TIANSHU_AUTH_TOKEN", token)));
            assertTrue(failure.getMessage().contains("authToken"));
            assertFalse(failure.getMessage().contains("bad"));
        }
        String secret = UUID.randomUUID().toString();
        ServerOptions options = ServerOptions.fromEnvironment(Map.of(
                "TIANSHU_AUTH_TOKEN", secret, "TIANSHU_JDBC_PASSWORD", secret,
                "TIANSHU_JDBC_URL", "jdbc:mysql://db/tianshu?password=" + secret));
        assertFalse(options.toString().contains(secret));
        assertFalse(options.authenticator().toString().contains(secret));
        assertTrue(options.authenticator().verify(Map.of("authorization", "bearer " + secret)));
        assertFalse(options.authenticator().verify(Map.of("Authorization", "Bearer " + secret + "X")));
    }

    @Test
    void testLongPollCheckIntervalStartsWithRetentionAndKeepsActiveWorkers() throws IOException {
        ServerOptions options = ServerOptions.fromEnvironment(Map.of(
                "TIANSHU_PORT", "0", "TIANSHU_JDBC_URL", "jdbc:h2:mem:" + UUID.randomUUID(),
                "TIANSHU_POLL_CHECK_INTERVAL", "PT11S",
                "TIANSHU_HEARTBEAT_INTERVAL", "PT6M", "TIANSHU_LEASE_DURATION", "PT18M"));
        try (TianshuServerApplication server = TianshuServerApplication.start(options)) {
            assertTrue(server.getPort() > 0);
            assertEquals(Duration.ofMinutes(18), options.settings().workerExpiry());
        }
    }

    @Test
    void testRejectsInvalidOriginsAndOutOfRangeSchedulingSettings() {
        for (String origin : List.of("*", "null", "https://user@console", "https://console/path",
                "https://console?debug", "http://console:65536", "file:///tmp")) {
            assertThrows(IllegalArgumentException.class,
                    () -> ServerOptions.fromEnvironment(Map.of("TIANSHU_ALLOWED_ORIGIN", origin)));
        }
        for (String key : List.of("TIANSHU_HEARTBEAT_INTERVAL", "TIANSHU_LEASE_DURATION",
                "TIANSHU_POLL_CHECK_INTERVAL", "TIANSHU_HISTORY_RETENTION")) {
            for (String value : List.of("PT-1S", "PT0.000001S", "PT9223372036854775807S")) {
                IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                        () -> ServerOptions.fromEnvironment(Map.of(key, value)));
                assertTrue(error.getMessage().contains(key), error::getMessage);
            }
        }
        for (String disabled : List.of("0", "off", "NONE", "PT0S")) {
            assertNull(ServerOptions.fromEnvironment(Map.of("TIANSHU_HISTORY_RETENTION", disabled))
                    .settings().historyRetention());
        }
    }

    @Test
    void testFromEnvironmentDisablesRetentionAndRejectsInvalidInputs() {
        ServerOptions disabled = ServerOptions.fromEnvironment(Map.of("TIANSHU_HISTORY_RETENTION", "none"));
        assertNull(disabled.settings().historyRetention());

        assertThrows(IllegalArgumentException.class,
                () -> ServerOptions.fromEnvironment(Map.of("TIANSHU_PORT", "not-a-number")));
        assertThrows(IllegalArgumentException.class,
                () -> ServerOptions.fromEnvironment(Map.of("TIANSHU_DB_POOL_SIZE", "0")));
        assertThrows(IllegalArgumentException.class,
                () -> ServerOptions.fromEnvironment(Map.of("TIANSHU_DB_POOL_SIZE", "2147483647")));
        assertThrows(IllegalArgumentException.class,
                () -> ServerOptions.fromEnvironment(Map.of("TIANSHU_POLL_CHECK_INTERVAL", "PT0S")));
        assertThrows(IllegalArgumentException.class,
                () -> ServerOptions.fromEnvironment(Map.of("TIANSHU_LEASE_DURATION", "30s")));
        assertThrows(IllegalArgumentException.class,
                () -> WindTransportAuthenticator.bearerToken("   "));
        assertThrows(IllegalArgumentException.class,
                () -> WindTransportAuthenticator.bearerToken("bad\r\nheader"));
    }
}
