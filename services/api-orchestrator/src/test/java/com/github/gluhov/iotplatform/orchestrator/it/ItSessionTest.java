package com.github.gluhov.iotplatform.orchestrator.it;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.auth.BrowserIdentityClient;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.session.RedisSessionAdapter;
import com.github.gluhov.iotplatform.orchestrator.domain.model.BrowserSession;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import java.util.concurrent.TimeUnit;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
@org.springframework.boot.test.context.SpringBootTest(webEnvironment = org.springframework.boot.test.context.SpringBootTest.WebEnvironment.RANDOM_PORT)
class ItSessionTest implements ItDeviceWithEventsTest {
    private static final String ORIGIN = "https://app.example.invalid";
    private static final String BROWSER = "Mozilla/5.0 (X11; Linux x86_64) Firefox/130.0";
    private static final String KEY = Base64.getEncoder().encodeToString(new SecureRandom().generateSeed(32));
    @org.springframework.boot.test.web.server.LocalServerPort
    int port;
    @MockitoSpyBean BrowserIdentityClient identity;
    @MockitoSpyBean RedisSessionAdapter storage;
    @org.springframework.beans.factory.annotation.Autowired
    org.springframework.security.web.server.WebFilterChainProxy security;
    @org.springframework.beans.factory.annotation.Autowired tools.jackson.databind.ObjectMapper mapper;
    @org.springframework.beans.factory.annotation.Autowired com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.AxonOperationStore journal;
    @org.springframework.test.context.bean.override.mockito.MockitoBean com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.SagaOwners owners;
    @Container static final GenericContainer<?> AXON = new GenericContainer<>("axoniq/axonserver:2026.0.0")
            .withEnv("AXONIQ_AXONSERVER_STANDALONEDCB", "true").withExposedPorts(8124);
    @Container static final org.testcontainers.postgresql.PostgreSQLContainer CURSOR =
            new org.testcontainers.postgresql.PostgreSQLContainer("postgres:18.6-alpine").withPassword(UUID.randomUUID().toString());

    @org.springframework.test.context.DynamicPropertySource
    static void properties(org.springframework.test.context.DynamicPropertyRegistry properties) {
        properties.add("axon.axonserver.enabled", () -> false);
        properties.add("spring.data.redis.host", REDIS::getHost);
        properties.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        properties.add("session.issuer", () -> "http://" + KEYCLOAK.getHost() + ":" + KEYCLOAK.getMappedPort(8080) + "/realms/iot-platform");
        properties.add("internal.client-id", () -> "api-orchestrator-internal");
        properties.add("downstream.device-url", ItDeviceWithEventsTest::resourceUrl);
        properties.add("downstream.event-url", ItDeviceWithEventsTest::resourceUrl);
        properties.add("internal.client-secret", () -> SERVICE_SECRET);
        properties.add("session.client-id", () -> "api-orchestrator-bff");
        properties.add("session.client-secret", () -> CLIENT_SECRET);
        properties.add("session.key", () -> KEY);
        properties.add("session.origin", () -> ORIGIN);
        properties.add("orchestrator.rate.window", () -> "2m");
        properties.add("orchestrator.rate.ip-limit", () -> 100);
        properties.add("orchestrator.rate.account-limit", () -> 20);
        properties.add("orchestrator.rate.start-limit", () -> 3);
        properties.add("saga.enabled", () -> true);
        properties.add("saga.deadline", () -> "10m");
        properties.add("saga.axon.client-id", () -> "session-it");
        properties.add("saga.axon.component-name", () -> "session-test");
        properties.add("saga.axon.host", AXON::getHost);
        properties.add("saga.axon.port", () -> AXON.getMappedPort(8124));
        properties.add("saga.axon.context", () -> "default");
        properties.add("saga.axon.timeout", () -> "5s");
        properties.add("saga.postgres.url", CURSOR::getJdbcUrl);
        properties.add("saga.postgres.username", CURSOR::getUsername);
        properties.add("saga.postgres.password", CURSOR::getPassword);
        properties.add("saga.page-size", () -> 10);
        properties.add("saga.scheduler.interval", () -> "1h");
        properties.add("saga.review.interval", () -> "1h");
        properties.add("router-manager.grpc-target", () -> "localhost:1");
        properties.add("router-manager.grpc-deadline", () -> "2s");
        properties.add("orchestrator.resilience.deadline", () -> "8s");
        properties.add("orchestrator.resilience.reserve", () -> "100ms");
        properties.add("orchestrator.resilience.background-budget", () -> "6s");
        properties.add("orchestrator.resilience.attempt-timeout", () -> "4s");
        properties.add("orchestrator.resilience.concurrency", () -> 4);
        properties.add("orchestrator.resilience.window-size", () -> 10);
        properties.add("orchestrator.resilience.failure-threshold", () -> 50);
        properties.add("orchestrator.resilience.open-duration", () -> "5s");
        properties.add("orchestrator.resilience.max-attempts", () -> 3);
        properties.add("orchestrator.resilience.retry-base", () -> "20ms");
        properties.add("orchestrator.resilience.jitter", () -> 0.5);
        properties.add("session.timeout", () -> "5s");
        properties.add("session.ttl", () -> "10m");
        properties.add("session.refresh-skew", () -> "10s");
        properties.add("session.lease", () -> "15s");
    }
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final String ADMIN = "admin-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    private static final String ADMIN_PASSWORD = secret();
    private static final String CLIENT_SECRET = secret();
    private static final String USER = "user-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    private static final String USER_PASSWORD = secret();
    private static final String SERVICE_SECRET = secret();

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:8.6.7-alpine"))
            .withExposedPorts(6379).waitingFor(Wait.forLogMessage(".*Ready to accept connections.*\\n", 1));

    @Container
    static final GenericContainer<?> KEYCLOAK = new GenericContainer<>(DockerImageName.parse("quay.io/keycloak/keycloak:26.0.8"))
            .withEnv("KC_BOOTSTRAP_ADMIN_USERNAME", ADMIN)
            .withEnv("KC_BOOTSTRAP_ADMIN_PASSWORD", ADMIN_PASSWORD)
            .withEnv("KC_HEALTH_ENABLED", "true")
            .withCommand("start-dev", "--import-realm")
            .withCopyToContainer(org.testcontainers.utility.MountableFile.forClasspathResource("it/iot-platform-realm.json"), "/opt/keycloak/data/import/iot-platform-realm.json")
            .withExposedPorts(8080)
            .waitingFor(Wait.forHttp("/realms/iot-platform/.well-known/openid-configuration").forStatusCode(200).withStartupTimeout(Duration.ofMinutes(3)));

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    private String base() { return "http://" + KEYCLOAK.getHost() + ":" + KEYCLOAK.getMappedPort(8080); }

    private static boolean provisioned;

    @org.junit.jupiter.api.BeforeEach
    void provisionRealm() throws Exception {
        if (provisioned) return;
        bootstrapCredentials();
        reapplyRealmSettingsTwice();
        String admin = token(form("/realms/master/protocol/openid-connect/token", Map.of("grant_type", "password",
                "client_id", "admin-cli", "username", ADMIN, "password", ADMIN_PASSWORD))).get("access_token").asText();
        provisionServiceScopes(admin);
        provisioned = true;
    }

    @Test
    void givenConcurrentReads_whenExpired_thenRefreshOnce() throws Exception { refreshRace(false); }

    @Test
    void givenRefreshInFlight_whenLoggedOut_thenSessionStaysRevoked() throws Exception { refreshRace(true); }

    @Test
    void givenInvalidPassword_whenLogin_thenUnauthorized() throws Exception {
        assertLoginProblem(JSON.writeValueAsString(Map.of("username", USER, "password", secret())),
                ORIGIN, 401, "INVALID_CREDENTIALS");
    }

    @Test
    void givenMalformedLogin_whenValidated_thenBadRequest() throws Exception {
        assertLoginProblem("{}", ORIGIN, 400, "VALIDATION_FAILED");
        assertLoginProblem("{", ORIGIN, 400, "VALIDATION_FAILED");
    }

    @Test
    void givenForeignOrigin_whenLogin_thenForbiddenBeforeAuthentication() throws Exception {
        assertLoginProblem("{}", "https://other.example.invalid", 403, "ORIGIN_INVALID");
        verify(identity, never()).login(any(), any(), any());
    }

    @Test
    void givenExhaustedAccount_whenLoginWithDifferentCase_thenRejectBeforeKeycloak() throws Exception {
        String name = "limited-" + java.util.UUID.randomUUID();
        String body = JSON.writeValueAsString(Map.of("username", name, "password", secret()));
        for (int attempt = 0; attempt < 20; attempt++) {
            assertLoginProblem(body, ORIGIN, 401, "INVALID_CREDENTIALS");
        }
        String normalized = JSON.writeValueAsString(Map.of("username", name.toUpperCase(java.util.Locale.ROOT),
                "password", secret()));
        assertLoginProblem(normalized, ORIGIN, 429, "RATE_LIMITED");
        verify(identity, org.mockito.Mockito.times(20)).login(any(), any(), any());
    }

    private void assertLoginProblem(String body, String origin, int status, String code) throws Exception {
        var endpoint = URI.create("http://127.0.0.1:" + port + "/api/v1/session");
        var response = send(HttpRequest.newBuilder(endpoint).header("Origin", origin).header("User-Agent", BROWSER)
                .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body)));
        assertEquals(status, response.statusCode());
        if (status == 429) assertTrue(response.headers().firstValueAsLong("Retry-After").orElseThrow() > 0);
        assertTrue(response.headers().firstValue("Set-Cookie").isEmpty());
        assertTrue(response.headers().firstValue("Content-Type").orElseThrow().startsWith("application/problem+json"));
        var problem = JSON.readTree(response.body());
        assertEquals(code, problem.path("code").asText());
        assertEquals(status, problem.path("status").asInt());
        assertTrue(URI.create(problem.path("type").asText()).isAbsolute());
        assertFalse(problem.path("title").asText().isBlank());
        assertTrue(problem.path("traceId").asText().matches("[0-9a-f]{32}"));
        verify(storage, never()).create(any(), any(), any());
    }

    private record Browser(HttpRequest.Builder session, HttpRequest.Builder logout, String key) {}

    @Test
    void givenAuthenticatedInitiator_whenStartingUpdate_thenPersistOnlyOnceAndProtectStatus() throws Exception {
        var initiator = openBrowser(USER + "-initiator");
        var other = openBrowser(USER + "-updater");
        try {
            String root = "http://127.0.0.1:" + port + "/api/v1/";
            var start = initiator.logout().copy().uri(URI.create(root + "devices/one/agent-updates"))
                    .header("Content-Type", "application/json").header("Idempotency-Key", UUID.randomUUID().toString())
                    .POST(HttpRequest.BodyPublishers.ofString("{\"targetVersion\":\"2.14.7\"}"));
            var accepted = send(start.copy());
            assertEquals(202, accepted.statusCode());
            UUID id = UUID.fromString(JSON.readTree(accepted.body()).get("operationId").asText());
            URI location = URI.create(root + "agent-updates/" + id);
            assertEquals(location, URI.create(accepted.headers().firstValue("Location").orElseThrow()));
            assertEquals(200, send(initiator.session().copy().uri(location)).statusCode());
            var hidden = send(other.session().copy().uri(location));
            assertEquals(404, hidden.statusCode());
            assertEquals("OPERATION_NOT_FOUND", JSON.readTree(hidden.body()).get("code").asText());
            var repeated = send(start.copy());
            assertEquals(202, repeated.statusCode());
            assertEquals(id.toString(), JSON.readTree(repeated.body()).get("operationId").asText());
            var conflict = send(start.copy().POST(HttpRequest.BodyPublishers.ofString("{\"targetVersion\":\"2.14.8\"}")));
            assertEquals(409, conflict.statusCode());
            var limited = send(start.copy().uri(URI.create(root + "devices/two/agent-updates"))
                    .setHeader("Idempotency-Key", UUID.randomUUID().toString()));
            assertEquals(429, limited.statusCode());
            assertTrue(limited.headers().firstValueAsLong("Retry-After").orElseThrow() > 0);
            var events = journal.pending(-1, 10);
            assertEquals(1, events.size());
            assertEquals(id, events.getFirst().operationId());
            assertEquals("IDEMPOTENCY_CONFLICT", JSON.readTree(conflict.body()).get("code").asText());
        } finally {
            send(initiator.logout());
            send(other.logout());
        }
    }

    @Test
    void givenDuplicateCsrf_whenLogout_thenRejectWithoutRevocation() throws Exception {
        var browser = openBrowser();
        var rejected = send(browser.logout().copy().header("X-CSRF-Token", secret()));
        assertEquals(403, rejected.statusCode());
        assertEquals("CSRF_INVALID", JSON.readTree(rejected.body()).path("code").asText());
        assertEquals(200, send(browser.session()).statusCode());
        assertEquals(204, send(browser.logout()).statusCode());
    }

    @Test
    void givenDuplicateSessionCookie_whenReading_thenRejectAmbiguousIdentity() throws Exception {
        var browser = openBrowser();
        var request = browser.session().build();
        var cookies = request.headers().firstValue("Cookie").orElseThrow() + "; __Host-session=" + secret();
        assertEquals(401, send(browser.session().copy().setHeader("Cookie", cookies)).statusCode());
        assertEquals(204, send(browser.logout()).statusCode());
    }

    @Override
    public HttpResponse<String> readWithEvents(String device) throws Exception {
        var browser = openBrowser(USER + "-reader");
        try {
            var uri = URI.create("http://127.0.0.1:" + port + "/api/v1/devices/" + device
                    + "/with-events?from=2026-12-01T00:00:00Z&to=2026-12-02T00:00:00Z");
            return send(browser.session().copy().uri(uri));
        } finally {
            send(browser.logout());
        }
    }

    private Browser openBrowser() throws Exception {
        return openBrowser(USER);
    }

    private Browser openBrowser(String username) throws Exception {
        var endpoint = URI.create("http://127.0.0.1:" + port + "/api/v1/session");
        var result = send(HttpRequest.newBuilder(endpoint).header("Origin", ORIGIN).header("User-Agent", BROWSER)
                .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(
                        JSON.writeValueAsString(Map.of("username", username, "password", USER_PASSWORD)))));
        assertEquals(200, result.statusCode());
        String cookie = result.headers().firstValue("Set-Cookie").orElseThrow().split(";")[0];
        var session = HttpRequest.newBuilder(endpoint).header("Cookie", cookie).header("User-Agent", BROWSER);
        var logout = session.copy().uri(URI.create(endpoint + "/logout")).header("Origin", ORIGIN)
                .header("X-CSRF-Token", JSON.readTree(result.body()).get("csrfToken").asText())
                .POST(HttpRequest.BodyPublishers.noBody());
        String key = "orchestrator:session:v1:" + BrowserSession.hash(cookie.split("=", 2)[1]) + ":"
                + BrowserSession.fingerprint(BROWSER).orElseThrow();
        return new Browser(session, logout, key);
    }

    @Test
    void givenSeparateRoles_whenAuthorizingRoutes_thenMatchMethodAndResource() throws Exception {
        var reader = openBrowser(USER + "-reader");
        var updater = openBrowser(USER + "-updater");
        try {
            for (String path : java.util.List.of("/devices/agent-updates", "/devices/test/with-events")) {
                assertRoute(reader, path, false, 204);
                assertRoute(updater, path, false, 403);
            }
            assertRoute(reader, "/devices/test/agent-updates", true, 403);
            for (int i = 0; i < 3; i++) assertRoute(updater, "/devices/test/agent-updates", true, 204);
            assertRoute(updater, "/devices/other/agent-updates", true, 429);
            assertRoute(reader, "/agent-updates/operation", false, 403);
            assertRoute(updater, "/agent-updates/operation", false, 204);
            assertRoute(reader, "/unknown", false, 403);
        } finally {
            send(reader.logout());
            send(updater.logout());
        }
    }

    // Проверяем цепочку до контроллера: 204 здесь означает только допуск к обработчику.
    private void assertRoute(Browser browser, String path, boolean post, int status) {
        var headers = browser.logout().build().headers();
        var request = org.springframework.mock.http.server.reactive.MockServerHttpRequest
                .method(post ? org.springframework.http.HttpMethod.POST : org.springframework.http.HttpMethod.GET,
                        "/api/v1" + path)
                .header("User-Agent", BROWSER).header("Origin", ORIGIN)
                .header("X-CSRF-Token", headers.firstValue("X-CSRF-Token").orElseThrow())
                .cookie(new org.springframework.http.HttpCookie("__Host-session",
                        headers.firstValue("Cookie").orElseThrow().split("=", 2)[1])).build();
        var exchange = org.springframework.mock.web.server.MockServerWebExchange.from(request);
        var reached = new java.util.concurrent.atomic.AtomicBoolean();
        security.filter(exchange, allowed -> {
            reached.set(true);
            allowed.getResponse().setStatusCode(org.springframework.http.HttpStatus.NO_CONTENT);
            return allowed.getResponse().setComplete();
        }).block(Duration.ofSeconds(5));
        assertEquals(status, exchange.getResponse().getStatusCode().value(), path);
        assertEquals(status == 204, reached.get(), path);
        if (status == 429) assertTrue(Long.parseLong(exchange.getResponse().getHeaders().getFirst("Retry-After")) > 0);
    }

    private void refreshRace(boolean logoutDuringRefresh) throws Exception {
        var browser = openBrowser();
        var timeout = Duration.ofSeconds(5);
        var encoded = storage.read(browser.key()).block(timeout);
        var old = mapper.readValue(encoded, BrowserSession.class);
        var expiring = new BrowserSession(old.subject(), old.sid(), old.access(), old.refresh(), old.generation(),
                old.csrf(), java.time.Instant.now(), old.deadline());
        assertTrue(storage.replace(browser.key(), encoded, mapper.writeValueAsString(expiring), Duration.ofMinutes(1)).block(timeout));
        var received = new java.util.concurrent.CountDownLatch(1);
        Sinks.Empty<Void> resume = Sinks.empty();
        reset(identity);
        doAnswer(invocation -> {
            Mono<?> original = (Mono<?>) invocation.callRealMethod();
            return original.flatMap(value -> {
                received.countDown();
                return resume.asMono().thenReturn(value);
            });
        }).when(identity).refresh(any());
        var first = http.sendAsync(browser.session().build(), HttpResponse.BodyHandlers.discarding());
        try {
            assertTrue(received.await(4, TimeUnit.SECONDS));
            if (logoutDuringRefresh) {
                var response = send(browser.logout());
                assertTrue(response.statusCode() == 204 || response.statusCode() == 503);
                assertTrue(response.headers().firstValue("Set-Cookie").orElseThrow().contains("Max-Age=0"));
                resume.tryEmitEmpty();
                assertEquals(401, first.get(5, TimeUnit.SECONDS).statusCode());
                assertTrue(storage.read(browser.key()).blockOptional(timeout).isEmpty());
                assertEquals(401, send(browser.session()).statusCode());
            } else {
                var waiting = new java.util.concurrent.CountDownLatch(1);
                doAnswer(call -> {
                    Mono<?> acquired = (Mono<?>) call.callRealMethod();
                    return acquired.doOnNext(value -> {
                        if (Boolean.FALSE.equals(value)) waiting.countDown();
                    });
                }).when(storage).acquire(eq(browser.key() + ":refresh"), any(), any());
                var second = http.sendAsync(browser.session().build(), HttpResponse.BodyHandlers.discarding());
                assertTrue(waiting.await(3, TimeUnit.SECONDS), "Второй запрос не встретил занятую аренду");
                resume.tryEmitEmpty();
                assertEquals(200, first.get(5, TimeUnit.SECONDS).statusCode());
                assertEquals(200, second.get(5, TimeUnit.SECONDS).statusCode());
                assertEquals(1, mapper.readValue(storage.read(browser.key()).block(timeout), BrowserSession.class).generation());
                assertEquals(204, send(browser.logout()).statusCode());
            }
            verify(identity, times(1)).refresh(any());
        } finally {
            resume.tryEmitEmpty();
            reset(identity);
        }
    }

    @Test
    void givenKeycloakFailure_whenLogout_thenRevokeLocallyAndReportFailure() throws Exception {
        var browser = openBrowser();
        doReturn(Mono.error(new java.io.IOException())).when(identity).logout(any());
        var failure = send(browser.logout());
        assertEquals(503, failure.statusCode());
        assertEquals("REMOTE_LOGOUT_UNCONFIRMED", JSON.readTree(failure.body()).path("code").asText());
        assertTrue(failure.headers().firstValue("Set-Cookie").orElseThrow().contains("Max-Age=0"));
        assertTrue(storage.read(browser.key()).blockOptional(Duration.ofSeconds(5)).isEmpty());
    }

    @Test
    void givenPausedRedis_whenReadingSession_thenFailClosed() throws Exception {
        var active = openBrowser();
        try {
            assertEquals("OK", redis("CLIENT", "PAUSE", "6500", "ALL"));
            assertEquals(503, send(active.session()).statusCode());
        } finally {
            redis("CLIENT", "UNPAUSE");
            send(active.logout());
        }
    }

    @Test
    void givenBrowser_whenManagingSession_thenCheckFingerprintRoleAndCsrf() throws Exception {
        var endpoint = URI.create("http://127.0.0.1:" + port + "/api/v1/session");
        var body = JSON.writeValueAsString(Map.of("username", USER, "password", USER_PASSWORD));
        var login = HttpRequest.newBuilder(endpoint).header("User-Agent", BROWSER)
                .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body));
        assertEquals(403, send(login.copy().header("Origin", "https://other.example.invalid")).statusCode());
        var result = send(login.header("Origin", ORIGIN));
        assertEquals(200, result.statusCode());
        assertEquals("no-store", result.headers().firstValue("Cache-Control").orElseThrow());
        var payload = JSON.readTree(result.body());
        assertEquals(1, payload.size());
        var csrf = payload.get("csrfToken").asText();
        assertTrue(csrf.length() >= 32);
        var cookie = result.headers().firstValue("Set-Cookie").orElseThrow();
        assertTrue(cookie.startsWith("__Host-session="));
        var flags = cookie.toLowerCase(java.util.Locale.ROOT).split(";\\s*");
        for (var flag : java.util.List.of("secure", "httponly", "samesite=strict", "path=/")) {
            assertTrue(java.util.List.of(flags).contains(flag), flag);
        }
        assertFalse(java.util.Arrays.stream(flags).anyMatch(flag -> flag.startsWith("domain=")));
        var session = HttpRequest.newBuilder(endpoint).header("Cookie", cookie.split(";")[0]);
        assertEquals(401, send(session.copy().header("User-Agent", BROWSER.replace("Firefox", "Chrome"))).statusCode());
        assertEquals(401, send(session.copy().header("User-Agent", BROWSER.replace("Linux", "Windows NT"))).statusCode());
        var valid = send(session.copy().header("User-Agent", BROWSER.replace("130", "131")));
        assertEquals(200, valid.statusCode());
        assertTrue(csrf.equals(JSON.readTree(valid.body()).get("csrfToken").asText()));
        assertEquals(403, send(session.copy().uri(endpoint.resolve("/api/v1/devices/test")).header("User-Agent", BROWSER)).statusCode());
        var logout = session.copy().uri(URI.create(endpoint + "/logout")).header("Origin", ORIGIN)
                .header("User-Agent", BROWSER).POST(HttpRequest.BodyPublishers.noBody());
        assertEquals(403, send(logout.copy().header("X-CSRF-Token", secret())).statusCode());
        var ended = send(logout.header("X-CSRF-Token", csrf));
        assertEquals(204, ended.statusCode());
        assertTrue(ended.headers().firstValue("Set-Cookie").orElseThrow().contains("Max-Age=0"));
        assertEquals(401, send(session.header("User-Agent", BROWSER)).statusCode());
        String sessionKey = "orchestrator:session:v1:" + BrowserSession.hash(cookie.split(";", 2)[0].split("=", 2)[1]) + ":"
                + BrowserSession.fingerprint(BROWSER).orElseThrow();
        assertEquals("0", redis("EXISTS", sessionKey));
    }

    private HttpResponse<String> send(HttpRequest.Builder request) throws Exception {
        return http.send(request.timeout(Duration.ofSeconds(15)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private void bootstrapCredentials() throws Exception {
        String admin = token(form("/realms/master/protocol/openid-connect/token", Map.of("grant_type", "password", "client_id", "admin-cli", "username", ADMIN, "password", ADMIN_PASSWORD))).get("access_token").asText();
        ObjectNode client = JSON.createObjectNode().put("clientId", "api-orchestrator-bff").put("secret", CLIENT_SECRET).put("enabled", true).put("protocol", "openid-connect").put("publicClient", false).put("directAccessGrantsEnabled", true).put("standardFlowEnabled", false);
        client.putArray("protocolMappers").addObject().put("name", "browser-audience").put("protocol", "openid-connect")
                .put("protocolMapper", "oidc-audience-mapper").putObject("config")
                .put("included.custom.audience", "api-orchestrator-bff").put("access.token.claim", "true");
        assertEquals(201, postJson("/admin/realms/iot-platform/clients", client, admin));
        ObjectNode user = JSON.createObjectNode().put("username", USER).put("enabled", true).put("emailVerified", true).put("email", USER + "@example.invalid").put("firstName", "Session").put("lastName", "Test");
        user.putArray("requiredActions");
        user.putArray("credentials").addObject().put("type", "password").put("value", USER_PASSWORD).put("temporary", false);
        assertEquals(201, postJson("/admin/realms/iot-platform/users", user, admin));
        for (var entry : java.util.List.of(Map.entry("reader", "devices.read"), Map.entry("updater", "agents.update"), Map.entry("initiator", "agents.update"))) {
            var role = JSON.createObjectNode().put("name", entry.getValue());
            if (!entry.getKey().equals("initiator")) assertEquals(201, postJson("/admin/realms/iot-platform/roles", role, admin));
            String name = USER + "-" + entry.getKey();
            var account = user.deepCopy().put("username", name).put("email", name + "@example.invalid");
            assertEquals(201, postJson("/admin/realms/iot-platform/users", account, admin));
            String id = get("/admin/realms/iot-platform/users?exact=true&username=" + name, admin).get(0).get("id").asText();
            var mapping = JSON.createArrayNode().add(get("/admin/realms/iot-platform/roles/" + entry.getValue(), admin));
            assertEquals(204, postJson("/admin/realms/iot-platform/users/" + id + "/role-mappings/realm", mapping, admin));
        }
    }

    @Test
    void givenUserToken_whenRefreshedAndRevoked_thenRejectReuse() throws Exception {
        JsonNode first = token(form("/realms/iot-platform/protocol/openid-connect/token", Map.of("grant_type", "password", "client_id", "api-orchestrator-bff", "client_secret", CLIENT_SECRET, "username", USER, "password", USER_PASSWORD, "scope", "openid")));
        assertTrue(first.hasNonNull("access_token"));
        String initial = first.get("refresh_token").asText();
        JsonNode rotated = token(form("/realms/iot-platform/protocol/openid-connect/token", Map.of("grant_type", "refresh_token", "client_id", "api-orchestrator-bff", "client_secret", CLIENT_SECRET, "refresh_token", initial)));
        assertNotEquals(initial, rotated.get("refresh_token").asText());
        assertEquals(400, post("/realms/iot-platform/protocol/openid-connect/token", formBody(Map.of("grant_type", "refresh_token", "client_id", "api-orchestrator-bff", "client_secret", CLIENT_SECRET, "refresh_token", initial)), null).statusCode());
        String current = rotated.get("refresh_token").asText();
        int logout = post("/realms/iot-platform/protocol/openid-connect/logout", formBody(Map.of("client_id", "api-orchestrator-bff", "client_secret", CLIENT_SECRET, "refresh_token", current)), null).statusCode();
        assertTrue(logout == 200 || logout == 204);
        assertEquals(400, post("/realms/iot-platform/protocol/openid-connect/token", formBody(Map.of("grant_type", "refresh_token", "client_id", "api-orchestrator-bff", "client_secret", CLIENT_SECRET, "refresh_token", current)), null).statusCode());
    }

    private void reapplyRealmSettingsTwice() throws Exception {
        String adminToken = token(form("/realms/master/protocol/openid-connect/token", Map.of("grant_type", "password", "client_id", "admin-cli", "username", ADMIN, "password", ADMIN_PASSWORD))).get("access_token").asText();
        JsonNode current = get("/admin/realms/iot-platform", adminToken);
        assertTrue(current.isObject());
        ObjectNode update = (ObjectNode) current;
        update.put("revokeRefreshToken", true).put("refreshTokenMaxReuse", 0);
        for (int i = 0; i < 2; i++) assertTrue(put("/admin/realms/iot-platform", update, adminToken));
        JsonNode verified = get("/admin/realms/iot-platform", adminToken);
        assertTrue(verified.get("revokeRefreshToken").asBoolean());
        assertEquals(0, verified.get("refreshTokenMaxReuse").asInt());
        provisionServiceScopes(adminToken);
    }

    private int lastPutStatus;
    private boolean put(String path, JsonNode body, String bearer) throws Exception { lastPutStatus = request("PUT", path, JSON.writeValueAsString(body), bearer, "application/json").statusCode(); return lastPutStatus == 204 || lastPutStatus == 200; }

    private void provisionServiceScopes(String adminToken) throws Exception {
        String clientsPath = "/admin/realms/iot-platform/clients";
        JsonNode found = get(clientsPath + "?clientId=api-orchestrator-internal", adminToken);
        String id;
        if (found.isEmpty()) {
            ObjectNode client = JSON.createObjectNode().put("clientId", "api-orchestrator-internal").put("secret", SERVICE_SECRET).put("enabled", true).put("protocol", "openid-connect").put("publicClient", false).put("serviceAccountsEnabled", true).put("directAccessGrantsEnabled", false).put("standardFlowEnabled", false).put("fullScopeAllowed", false);
            client.putArray("defaultClientScopes");
            assertEquals(201, postJson(clientsPath, client, adminToken));
            found = get(clientsPath + "?clientId=api-orchestrator-internal", adminToken);
        }
        assertEquals(1, found.size()); id = found.get(0).get("id").asText();
        JsonNode scopes = get("/admin/realms/iot-platform/client-scopes", adminToken);
        for (String audience : new String[]{"device-service", "event-service", "router-manager"}) {
            String name = "access-" + audience; JsonNode match = null;
            for (JsonNode scope : scopes) if (name.equals(scope.path("name").asText())) { assertNull(match, "duplicate scope " + name); match = scope; }
            if (match == null) {
                ObjectNode mapper = JSON.createObjectNode().put("name", name).put("protocol", "openid-connect").put("protocolMapper", "oidc-audience-mapper");
                mapper.putObject("config").put("included.custom.audience", audience).put("access.token.claim", "true").put("id.token.claim", "false");
                ObjectNode scope = JSON.createObjectNode().put("name", name).put("protocol", "openid-connect"); scope.set("protocolMappers", JSON.createArrayNode().add(mapper));
                assertEquals(201, postJson("/admin/realms/iot-platform/client-scopes", scope, adminToken));
                scopes = get("/admin/realms/iot-platform/client-scopes", adminToken);
                for (JsonNode s : scopes) if (name.equals(s.path("name").asText())) match = s;
            }
            assertNotNull(match); String scopeId = match.get("id").asText();
            HttpResponse<String> attach = request("PUT", "/admin/realms/iot-platform/clients/" + id + "/optional-client-scopes/" + scopeId, "", adminToken, "application/json");
            assertEquals(204, attach.statusCode());
        }
    }

    @org.springframework.beans.factory.annotation.Autowired
    com.github.gluhov.iotplatform.orchestrator.adapter.out.auth.ServiceTokenClient serviceTokens;

    @Test
    void givenRepeatedProvisioning_whenIssuingServiceTokens_thenIsolateAudiences() throws Exception {
        String admin = token(form("/realms/master/protocol/openid-connect/token", Map.of("grant_type", "password", "client_id", "admin-cli", "username", ADMIN, "password", ADMIN_PASSWORD))).get("access_token").asText();
        for (int run = 0; run < 2; run++) {
            provisionServiceScopes(admin);
            for (String audience : new String[]{"device-service", "event-service", "router-manager"}) {
                assertTrue(serviceTokens.token(audience).block(Duration.ofSeconds(10)) != null);
                JsonNode issued = token(form("/realms/iot-platform/protocol/openid-connect/token", Map.of("grant_type", "client_credentials", "client_id", "api-orchestrator-internal", "client_secret", SERVICE_SECRET, "scope", "access-" + audience)));
                String[] parts = issued.get("access_token").asText().split("\\.");
                JsonNode claims = JSON.readTree(Base64.getUrlDecoder().decode(parts[1]));
                assertEquals("api-orchestrator-internal", claims.get("azp").asText());
                JsonNode aud = claims.get("aud");
                assertTrue(aud.isArray() ? aud.size() == 1 && audience.equals(aud.get(0).asText()) : audience.equals(aud.asText()), "unexpected audience: " + aud);
            }
        }
    }

    @Test
    void givenTwoWriters_whenUpdatingRedis_thenOnlyOneWins() throws Exception {
        String key = "session:cas:" + UUID.randomUUID(); String old = secret(), one = secret(), two = secret();
        assertEquals("OK", redis("SET", key, old));
        String lua = "if redis.call('GET',KEYS[1]) == ARGV[1] then redis.call('SET',KEYS[1],ARGV[2]); return 1 else return 0 end";
        var pool = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            var a = pool.submit(() -> redis("EVAL", lua, "1", key, old, one));
            var b = pool.submit(() -> redis("EVAL", lua, "1", key, old, two));
            assertEquals(1, Integer.parseInt(a.get()) + Integer.parseInt(b.get()));
            String winner = redis("GET", key); assertTrue(winner.equals(one) || winner.equals(two));
            assertEquals("0", redis("EVAL", lua, "1", key, old, secret()));
            assertEquals("1", redis("DEL", key));
        } finally { pool.shutdownNow(); }
    }

    private String redis(String... args) throws Exception {
        String[] command = new String[args.length + 2];
        command[0] = "redis-cli"; command[1] = "--raw";
        System.arraycopy(args, 0, command, 2, args.length);
        var result = REDIS.execInContainer(command);
        assertEquals(0, result.getExitCode(), result.getStderr());
        return result.getStdout().trim();
    }

    private JsonNode token(HttpResponse<String> response) throws Exception {
        assertEquals(200, response.statusCode());
        return JSON.readTree(response.body());
    }
    private HttpResponse<String> form(String path, Map<String,String> fields) throws Exception { return post(path, formBody(fields), null); }
    private static String formBody(Map<String,String> fields) { return fields.entrySet().stream().map(e -> enc(e.getKey()) + "=" + enc(e.getValue())).collect(java.util.stream.Collectors.joining("&")); }
    private static String enc(String value) { return URLEncoder.encode(value, StandardCharsets.UTF_8); }
    private HttpResponse<String> post(String path, String body, String bearer) throws Exception { return request("POST", path, body, bearer, "application/x-www-form-urlencoded"); }
    private int postJson(String path, JsonNode body, String bearer) throws Exception { return request("POST", path, JSON.writeValueAsString(body), bearer, "application/json").statusCode(); }
    private HttpResponse<String> request(String method, String path, String body, String bearer, String type) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(base() + path)).timeout(Duration.ofSeconds(20)).header("Content-Type", type).method(method, HttpRequest.BodyPublishers.ofString(body));
        if (bearer != null) b.header("Authorization", "Bearer " + bearer);
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }
    private JsonNode get(String path, String bearer) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(base() + path))
                .header("Authorization", "Bearer " + bearer).GET().build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode());
        return JSON.readTree(response.body());
    }
    private static String secret() { byte[] bytes = new byte[36]; RANDOM.nextBytes(bytes); return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes); }
}
