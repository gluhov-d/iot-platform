package com.github.gluhov.iotplatform.eventservice.it;

import com.clickhouse.jdbc.ClickHouseDataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.clickhouse.ClickHouseContainer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.MountableFile;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.Properties;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ItEventClickHouseBudgetTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final String SECRET = UUID.randomUUID().toString();
    private static final String CURSOR_KEY = java.util.Base64.getEncoder()
            .encodeToString(new java.security.SecureRandom().generateSeed(32));

    @LocalServerPort int port;

    @Container static final ClickHouseContainer CH = new ClickHouseContainer("clickhouse/clickhouse-server:26.2.19-alpine");
    @Container static final GenericContainer<?> KC = new GenericContainer<>("quay.io/keycloak/keycloak:26.0.8")
            .withEnv("KEYCLOAK_ORCHESTRATOR_INTERNAL_SECRET", SECRET)
            .withEnv("KEYCLOAK_ORCHESTRATOR_BFF_SECRET", UUID.randomUUID().toString())
            .withEnv("DEVICE_SERVICE_READER_SECRET", UUID.randomUUID().toString())
            .withEnv("DEVICE_SERVICE_CONSUMER_SECRET", UUID.randomUUID().toString())
            .withEnv("ROUTER_MANAGER_READER_SECRET", UUID.randomUUID().toString())
            .withEnv("ROUTER_MANAGER_CONSUMER_SECRET", UUID.randomUUID().toString())
            .withCopyToContainer(MountableFile.forHostPath("../../infrastructure/config/keycloak/iot-platform-realm.json"),
                    "/opt/keycloak/data/import/iot-platform-realm.json")
            .withCommand("start-dev", "--import-realm").withExposedPorts(8080)
            .waitingFor(Wait.forHttp("/realms/iot-platform/.well-known/openid-configuration").forStatusCode(200));

    private static String issuer() { return "http://" + KC.getHost() + ":" + KC.getMappedPort(8080) + "/realms/iot-platform"; }

    @DynamicPropertySource static void settings(DynamicPropertyRegistry properties) {
        properties.add("spring.security.oauth2.resourceserver.jwt.issuer-uri", ItEventClickHouseBudgetTest::issuer);
        properties.add("spring.security.oauth2.resourceserver.jwt.jwk-connect-timeout", () -> Duration.ofSeconds(2));
        properties.add("spring.security.oauth2.resourceserver.jwt.jwk-read-timeout", () -> Duration.ofSeconds(2));
        properties.add("spring.datasource.url", CH::getJdbcUrl);
        properties.add("spring.datasource.username", CH::getUsername);
        properties.add("spring.datasource.password", CH::getPassword);
        properties.add("spring.datasource.driver-class-name", () -> "com.clickhouse.jdbc.ClickHouseDriver");
        properties.add("events.cursor-key", () -> CURSOR_KEY);
        properties.add("events.default-limit", () -> 1);
        properties.add("events.clickhouse.max-execution-time-seconds", () -> 3);
        properties.add("events.clickhouse.max-rows-to-read", () -> 1000);
        properties.add("events.clickhouse.max-bytes-to-read", () -> 67108864);
        properties.add("events.topic", () -> "events");
        properties.add("events.publish-timeout", () -> "2s");
        properties.add("SCHEMA_REGISTRY_URL", () -> "http://127.0.0.1:1");
        properties.add("EVENT_KAFKA_MAX_BLOCK_MS", () -> 1000);
        properties.add("EVENT_KAFKA_DELIVERY_TIMEOUT_MS", () -> 3000);
        properties.add("EVENT_KAFKA_REQUEST_TIMEOUT_MS", () -> 1000);
    }

    @BeforeAll static void createHistory() throws Exception {
        var props = new Properties();
        props.setProperty("user", CH.getUsername());
        props.setProperty("password", CH.getPassword());
        try (var connection = new ClickHouseDataSource(CH.getJdbcUrl(), props).getConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE DATABASE IF NOT EXISTS iot_platform");
            sql.execute("""
                    CREATE TABLE iot_platform.device_events (device_id String, event_id String, event_date Date,
                      timestamp_ms Int64, event_type LowCardinality(String), ingested_at DateTime64(3, 'UTC'),
                      source_system String DEFAULT '', payload Nullable(String)) ENGINE=ReplacingMergeTree(ingested_at)
                      PARTITION BY event_date ORDER BY (device_id,event_date,timestamp_ms,event_id)
                    """);
            long start = Instant.parse("2026-12-10T00:00:00Z").toEpochMilli();
            sql.execute(("""
                    INSERT INTO iot_platform.device_events (device_id,event_id,event_date,timestamp_ms,event_type,ingested_at)
                    SELECT 'scan-fixture', concat('scan-', toString(number)), toDate('2026-12-10'), %d + number,
                      'SCAN', now64() FROM numbers(100000)
                    """).formatted(start));
        }
    }

    @Test void givenReadBudgetExceeded_whenGettingOrPaging_thenReturn503WithoutPartialPage() throws Exception {
        String token = token();
        var byId = get("/api/v1/events/not-present", token);
        assertBudgetProblem(byId);
        var page = get("/api/v1/devices/scan-fixture/events?from=2026-12-10T00:00:00Z&to=2026-12-11T00:00:00Z&limit=100", token);
        assertBudgetProblem(page);
        assertFalse(JSON.readTree(page.body()).has("items"), page.body());
    }

    private static void assertBudgetProblem(HttpResponse<String> response) throws Exception {
        assertEquals(503, response.statusCode(), response.body());
        assertTrue(response.headers().firstValue("Content-Type").orElseThrow().startsWith("application/problem+json"));
        assertEquals("EVENT_STORE_UNAVAILABLE", JSON.readTree(response.body()).path("code").asText());
    }

    private HttpResponse<String> get(String path, String token) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path)).timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer " + token).GET().build();
        return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static String token() throws Exception {
        String form = "grant_type=client_credentials&client_id=api-orchestrator-internal&client_secret=" + SECRET + "&scope=access-event-service";
        var request = HttpRequest.newBuilder(URI.create(issuer() + "/protocol/openid-connect/token")).timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/x-www-form-urlencoded").POST(HttpRequest.BodyPublishers.ofString(form)).build();
        var result = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, result.statusCode());
        return JSON.readTree(result.body()).get("access_token").asText();
    }
}
