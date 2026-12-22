package com.github.gluhov.iotplatform.orchestrator.it;

import com.github.gluhov.iotplatform.orchestrator.adapter.in.http.AgentUpdatesController;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.AxonOperationStore;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.SagaCursor;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.SagaProcessor;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.SagaWorker;
import com.github.gluhov.iotplatform.orchestrator.api.model.AgentUpdateRequest;
import com.github.gluhov.iotplatform.orchestrator.domain.model.BrowserSession;
import io.axoniq.axonserver.connector.AxonServerConnectionFactory;
import io.axoniq.axonserver.connector.impl.ServerAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Mono;
import tools.jackson.databind.ObjectMapper;

import javax.sql.DataSource;
import org.postgresql.ds.PGSimpleDataSource;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** AC-01: принятие через контроллер, затем восстановление промышленным процессором после JVM restart. */
@Testcontainers
@Timeout(120)
class ItSagaRestartTest {
    @Container static final GenericContainer<?> AXON = new GenericContainer<>("axoniq/axonserver:2026.0.0")
            .withEnv("AXONIQ_AXONSERVER_STANDALONEDCB", "true").withExposedPorts(8124);
    @Container static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18.6-alpine").withPassword(id());

    private static String id() { return UUID.randomUUID().toString(); }
    private static AxonServerConnectionFactory client() {
        return AxonServerConnectionFactory.forClient("saga-restart-it", id())
                .routingServers(new ServerAddress(AXON.getHost(), AXON.getMappedPort(8124))).build();
    }
    private static AxonOperationStore store(io.axoniq.axonserver.connector.event.DcbEventChannel channel) {
        return new AxonOperationStore(channel, new ObjectMapper(), Duration.ofSeconds(10), Duration.ofMillis(20));
    }

    @Test
    void givenAcceptedUpdate_whenOrchestratorJvmRestarts_thenSetIsNotRepeated(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
        var probe = client();
        try {
            org.awaitility.Awaitility.await().atMost(45, TimeUnit.SECONDS)
                    .ignoreException(java.util.concurrent.ExecutionException.class)
                    .until(() -> probe.connect("default").dcbEventChannel().head().get(5, TimeUnit.SECONDS) != null);
        } finally { probe.shutdown(); }

        String device = id(), key = id(), version = "2.14.7-rc.9";
        String issuer = "it-issuer", subject = "it-subject";
        var session = new BrowserSession(subject, id(), null, null, 1, id(), Instant.now().plusSeconds(600), Instant.now().plusSeconds(600));
        var factory = client();
        var calls = new CopyOnWriteArrayList<String>();
        var owner = com.sun.net.httpserver.HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        owner.createContext("/set", exchange -> {
            try (exchange) {
                calls.add(exchange.getRequestMethod() + " " + exchange.getRequestURI() + " "
                        + new String(exchange.getRequestBody().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
                exchange.sendResponseHeaders(exchange.getRequestMethod().equals("POST") ? 202 : 200, -1);
            }
        });
        owner.start();
        try {
            var channel = factory.connect("default").dcbEventChannel();
            var journal = store(channel);
            var controller = new AgentUpdatesController(journal, Duration.ofHours(1), issuer);
            var exchange = MockServerWebExchange.from(MockServerHttpRequest.post("http://localhost/api/v1/devices/" + device + "/agent-updates").build());
            exchange.getAttributes().put(BrowserSession.class.getName(), session);
            String cp = System.getProperty("worker.cp");
            var receipt = dir.resolve("receipt");
            Process first = startWorker(cp, device, key, version, owner.getAddress().getPort(), receipt.toString());
            assertTrue(first.waitFor(30, TimeUnit.SECONDS));
            assertEquals(0, first.exitValue());
            UUID operation = UUID.fromString(java.nio.file.Files.readString(receipt));
            assertEquals("ACCEPTED", journal.state(operation).status());
            assertTrue(calls.isEmpty());

            Process restarted = startWorker(cp, "", "", "", owner.getAddress().getPort(), "resume");
            assertTrue(restarted.waitFor(30, TimeUnit.SECONDS));
            assertEquals(0, restarted.exitValue());
            assertEquals("SET_PENDING", journal.state(operation).status());
            assertTrue(journal.state(operation).started());
            assertEquals(List.of("POST /set/" + operation + ":agent-set " + version), calls,
                    "единственный SET должен сохранить исходную targetVersion и stepId");

            Process afterAttempt = startWorker(cp, "", "", "", owner.getAddress().getPort(), "reconcile");
            assertTrue(afterAttempt.waitFor(30, TimeUnit.SECONDS));
            assertEquals(0, afterAttempt.exitValue());
            assertEquals(1, calls.stream().filter(call -> call.startsWith("POST ")).count(), "после AttemptStarted повторного SET нет");
            assertTrue(calls.getLast().startsWith("GET /set/" + operation + ":agent-set "), calls.toString());
            assertEquals(version, journal.state(operation).accepted().targetVersion());
            assertEquals("CREATE_PENDING", journal.state(operation).status());
            assertEquals("router-1", journal.state(operation).routerId(), "oldVersion/routerId должны сохраниться из APPLIED SET");
            assertEquals("1.0", journal.state(operation).oldVersion());

            var status = controller.getAgentUpdate(operation, exchange).block();
            assertNotNull(status);
            assertEquals(operation, status.getBody().getOperationId());
            assertEquals(com.github.gluhov.iotplatform.orchestrator.api.model.AgentUpdateStatus.StatusEnum.RUNNING, status.getBody().getStatus());
        } finally { owner.stop(0); factory.shutdown(); }
    }

    private static Process startWorker(String cp, String device, String key, String version, int port, String mode) throws Exception {
        var builder = new ProcessBuilder(System.getProperty("java.home") + "/bin/java", "-cp", cp,
                Worker.class.getName(), device, key, version, Integer.toString(port), mode,
                AXON.getHost(), AXON.getMappedPort(8124).toString(), POSTGRES.getJdbcUrl(), POSTGRES.getUsername());
        builder.environment().put("IT_DB_PASSWORD", POSTGRES.getPassword());
        return builder.redirectOutput(ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.INHERIT).start();
    }

    public static class Worker {
        public static void main(String[] args) throws Exception {
            var factory = AxonServerConnectionFactory.forClient("saga-restart-worker", id())
                    .routingServers(new ServerAddress(args[5], Integer.parseInt(args[6]))).build();
            try {
                var journal = store(factory.connect("default").dcbEventChannel());
                if (!args[0].isEmpty()) {
                    var controller = new AgentUpdatesController(journal, Duration.ofHours(1), "it-issuer");
                    var exchange = MockServerWebExchange.from(MockServerHttpRequest.post("http://localhost/api/v1/devices/" + args[0] + "/agent-updates").build());
                    var session = new BrowserSession("it-subject", id(), null, null, 1, id(), Instant.now().plusSeconds(60), Instant.now().plusSeconds(60));
                    exchange.getAttributes().put(BrowserSession.class.getName(), session);
                    var accepted = controller.startAgentUpdate(args[0], java.net.URI.create("http://localhost"), session.csrf(), args[1],
                            Mono.just(new AgentUpdateRequest().targetVersion(args[2])), null, exchange).block();
                    assertEquals(202, accepted.getStatusCode().value());
                    UUID operation = accepted.getBody().getOperationId();
                    assertEquals("/api/v1/agent-updates/" + operation, accepted.getHeaders().getLocation().getPath());
                    java.nio.file.Files.writeString(java.nio.file.Path.of(args[4]), operation.toString());
                    return;
                }
                var cursor = new SagaCursor(dataSourceFrom(args[7], args[8], System.getenv("IT_DB_PASSWORD")));
                var worker = new SagaWorker(journal, (state, lookup) -> {
                    try {
                        var request = HttpRequest.newBuilder(java.net.URI.create("http://127.0.0.1:" + args[3] + "/set/" + state.accepted().operationId() + ":agent-set"))
                                .timeout(Duration.ofSeconds(5));
                        if (state.step() != com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.Step.SET) throw new AssertionError();
                        if (lookup) request.GET();
                        else request.POST(HttpRequest.BodyPublishers.ofString(state.accepted().targetVersion()));
                        var response = HttpClient.newHttpClient().send(request.build(), HttpResponse.BodyHandlers.discarding());
                        if (!lookup || response.statusCode() != 200) return new SagaWorker.Reply(com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.Outcome.UNKNOWN, null, null, null);
                        return new SagaWorker.Reply(com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.Outcome.CONFIRMED, "router-1", "1.0", null);
                    } catch (Exception failure) { throw new IllegalStateException(failure); }
                });
                new SagaProcessor(journal, cursor, worker, 10).tick();
            } finally { factory.shutdown(); }
        }
        private static DataSource dataSourceFrom(String url, String user, String password) {
            var ds = new PGSimpleDataSource(); ds.setURL(url); ds.setUser(user); ds.setPassword(password); return ds;
        }
    }
}
