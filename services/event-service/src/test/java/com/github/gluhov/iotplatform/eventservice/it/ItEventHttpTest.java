package com.github.gluhov.iotplatform.eventservice.it;

import com.clickhouse.jdbc.ClickHouseDataSource;
import com.github.gluhov.iotplatform.events.avro.DeviceEvent;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;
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
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ItEventHttpTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final String SECRET = UUID.randomUUID().toString();
    private static final String PATH = "/api/v1/devices/d1/events?from=2026-12-10T00:00:00Z&to=2026-12-12T00:00:00Z";
    @LocalServerPort int port;
    @MockitoBean KafkaTemplate<String, DeviceEvent> kafka;
    private static final String CURSOR_KEY = java.util.Base64.getEncoder().encodeToString(new java.security.SecureRandom().generateSeed(32));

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
        properties.add("spring.security.oauth2.resourceserver.jwt.issuer-uri", ItEventHttpTest::issuer);
        properties.add("spring.security.oauth2.resourceserver.jwt.jwk-connect-timeout", () -> Duration.ofSeconds(2));
        properties.add("spring.security.oauth2.resourceserver.jwt.jwk-read-timeout", () -> Duration.ofSeconds(2));
        properties.add("spring.datasource.url", CH::getJdbcUrl);
        properties.add("spring.datasource.username", CH::getUsername);
        properties.add("spring.datasource.password", CH::getPassword);
        properties.add("spring.datasource.driver-class-name", () -> "com.clickhouse.jdbc.ClickHouseDriver");
        properties.add("events.cursor-key", () -> CURSOR_KEY);
        properties.add("events.default-limit", () -> 1);
        properties.add("events.clickhouse.max-execution-time-seconds", () -> 3);
        properties.add("events.clickhouse.max-rows-to-read", () -> 1_000_000);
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
            long end = Instant.parse("2026-12-12T00:00:00Z").toEpochMilli();
            sql.execute("""
                    INSERT INTO iot_platform.device_events (device_id,event_id,event_date,timestamp_ms,event_type,ingested_at) VALUES
                    ('d1','start','2026-12-10',%d,'A',now64()),('d1','a','2026-12-10',%d,'B',now64()),
                    ('d1','b','2026-12-10',%d,'C',now64()),('d1','end','2026-12-12',%d,'D',now64()),
                    ('d2','a','2026-12-10',%d,'B',now64())
                    """.formatted(start, start + 1, start + 1, end, start + 1));
            sql.execute("""
                    INSERT INTO iot_platform.device_events
                      (device_id,event_id,event_date,timestamp_ms,event_type,ingested_at,payload) VALUES
                    ('d3','bad-json','2026-12-10',%d,'B',now64(),'offline'),
                    ('d3','bad-array','2026-12-10',%d,'B',now64(),'[1,2]'),
                    ('d3','good-json','2026-12-10',%d,'B',now64(),'{"k":1}')
                    """.formatted(start + 10, start + 11, start + 12));
        }
    }

    @Test void givenTies_whenPaging_thenRespectBothWindowEdgesAndBindCursor() throws Exception {
        String token = token("access-event-service");
        var first = get(PATH + "&limit=2", token);
        assertEquals(200, first.statusCode());
        var page = JSON.readTree(first.body());
        assertEquals(2, page.path("items").size());
        assertEquals("b", page.at("/items/0/eventId").asText());
        assertEquals("a", page.at("/items/1/eventId").asText());
        String cursor = page.get("nextCursor").asText();
        var second = get(PATH + "&limit=2&cursor=" + cursor, token);
        assertEquals(200, second.statusCode());
        var last = JSON.readTree(second.body());
        assertEquals(1, last.path("items").size());
        assertEquals("start", last.at("/items/0/eventId").asText());
        assertEquals(400, get(PATH.replace("/d1/", "/d2/") + "&limit=2&cursor=" + cursor, token).statusCode());
        assertEquals(400, get(PATH + "&limit=2&cursor=" + cursor + "x", token).statusCode());
    }

    @Test void givenStringOrInvalidPayload_whenReading_thenPayloadIsNullAndPageSurvives() throws Exception {
        String token = token("access-event-service");
        var byId = get("/api/v1/events/bad-json", token);
        assertEquals(200, byId.statusCode());
        var event = JSON.readTree(byId.body());
        assertExplicitNullPayload(event, byId.body());
        var objectById = get("/api/v1/events/good-json", token);
        assertEquals(200, objectById.statusCode());
        var objectEvent = JSON.readTree(objectById.body());
        assertTrue(objectEvent.path("payload").isObject(), objectById.body());
        assertEquals(1, objectEvent.at("/payload/k").asInt(), objectById.body());
        var page = get("/api/v1/devices/d3/events?from=2026-12-10T00:00:00Z&to=2026-12-12T00:00:00Z&limit=100", token);
        assertEquals(200, page.statusCode());
        var items = JSON.readTree(page.body()).path("items");
        assertEquals(3, items.size(), page.body());
        for (var item : items) {
            if ("good-json".equals(item.path("eventId").asText())) {
                assertTrue(item.path("payload").isObject(), item.toString());
                assertEquals(1, item.at("/payload/k").asInt(), item.toString());
            } else {
                assertExplicitNullPayload(item, item.toString());
            }
        }
    }

    private static void assertExplicitNullPayload(JsonNode event, String body) {
        assertTrue(event.has("payload"), "payload должен присутствовать явно: " + body);
        assertTrue(event.get("payload").isNull(), body);
    }

    @Test void givenInvalidDeviceId_whenListing_thenBadRequest() throws Exception {
        String token = token("access-event-service");
        assertEquals(400, get("/api/v1/devices/a%20b/events?from=2026-12-10T00:00:00Z&to=2026-12-12T00:00:00Z", token).statusCode());
    }

    @Test void givenHistory_whenLookingUpById_thenDistinguishAbsentAndAmbiguous() throws Exception {
        String token = token("access-event-service");
        assertEquals(200, get("/api/v1/events/b", token).statusCode());
        assertEquals(404, get("/api/v1/events/missing", token).statusCode());
        assertEquals(409, get("/api/v1/events/a", token).statusCode());
    }

    @Test void givenInvalidWindowOrLimit_whenListing_thenReturnProblem() throws Exception {
        String token = token("access-event-service");
        for (var path : List.of(PATH + "&limit=101", PATH.replace("2026-12-12", "2026-12-10"), PATH.replace("2026-12-12", "2027-01-20"))) {
            var response = get(path, token);
            assertEquals(400, response.statusCode());
            assertTrue(response.headers().firstValue("Content-Type").orElseThrow().startsWith("application/problem+json"));
            assertTrue(JSON.readTree(response.body()).path("traceId").asText().matches("[0-9a-f]{32}"));
        }
    }

    @Test void givenMissingOrForeignToken_whenListing_thenUnauthorized() throws Exception {
        for (String token : List.of("", "invalid", token("access-device-service"), token("access-device-service%20access-event-service"))) {
            assertEquals(401, get(PATH, token).statusCode());
        }
    }

    @Test void givenConfiguredLimit_whenOmitted_thenUseEnvironment() throws Exception {
        var response = get(PATH, token("access-event-service"));
        assertEquals(200, response.statusCode());
        assertEquals(1, JSON.readTree(response.body()).path("items").size());
    }

    @Test void givenSerializationFailure_whenPublishing_thenProveNoDelivery() throws Exception {
        when(kafka.send(eq("events"), eq("d1"), any(DeviceEvent.class)))
                .thenThrow(new org.apache.kafka.common.errors.SerializationException("invalid record"));
        var response = post("""
                {"deviceId":"d1","eventId":"e","timestampMs":1,"eventType":"A"}
                """);
        assertEquals(503, response.statusCode());
        assertEquals("KAFKA_PUBLISH_FAILED", JSON.readTree(response.body()).path("code").asText());
    }

    @Test void givenUnknownAck_whenPublishing_thenNoFalseSuccess() throws Exception {
        when(kafka.send(eq("events"), eq("d1"), any(DeviceEvent.class))).thenReturn(new java.util.concurrent.CompletableFuture<>());
        String body = """
                {"deviceId":"d1","eventId":"audit","timestampMs":1800000000000,"eventType":"AGENT_UPDATE_ACCEPTED"}
                """;
        var response = post(body);
        assertEquals(503, response.statusCode());
        assertEquals("KAFKA_PUBLISH_UNKNOWN", JSON.readTree(response.body()).path("code").asText());
        verify(kafka).send(eq("events"), eq("d1"), argThat(event -> event.getDevice() == null
                && "api-orchestrator".contentEquals(event.getSourceSystem())));
    }

    @Test void givenForgedSource_whenPublishing_thenRejectBeforeKafka() throws Exception {
        var response = post("""
                {"deviceId":"d1","eventId":"e","timestampMs":1,"eventType":"A","sourceSystem":"foreign"}
                """);
        assertEquals(400, response.statusCode());
        verify(kafka, never()).send(anyString(), anyString(), any(DeviceEvent.class));
    }

    private HttpResponse<String> post(String body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/v1/events"))
                .header("Content-Type", "application/json").header("Authorization", "Bearer " + token("access-event-service"))
                .timeout(Duration.ofSeconds(10)).POST(HttpRequest.BodyPublishers.ofString(body)).build();
        return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path, String token) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path)).timeout(Duration.ofSeconds(10));
        if (!token.isBlank()) request.header("Authorization", "Bearer " + token);
        return HTTP.send(request.GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String token(String scope) throws Exception {
        String form = "grant_type=client_credentials&client_id=api-orchestrator-internal&client_secret=" + SECRET + "&scope=" + scope;
        var request = HttpRequest.newBuilder(URI.create(issuer() + "/protocol/openid-connect/token")).timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/x-www-form-urlencoded").POST(HttpRequest.BodyPublishers.ofString(form)).build();
        var result = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, result.statusCode());
        return JSON.readTree(result.body()).get("access_token").asText();
    }
}
