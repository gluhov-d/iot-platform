package com.github.gluhov.iotplatform.orchestrator.it;

import com.google.protobuf.ByteString;
import com.sun.net.httpserver.HttpServer;
import io.axoniq.axonserver.connector.AxonServerConnectionFactory;
import io.axoniq.axonserver.connector.event.DcbEventChannel;
import io.axoniq.axonserver.connector.impl.ServerAddress;
import io.axoniq.axonserver.grpc.event.dcb.*;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.messaging.core.unitofwork.transaction.jdbc.JdbcTransactionalExecutorProvider;
import org.axonframework.messaging.eventhandling.processing.streaming.token.GlobalSequenceTrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.JdbcTokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.JdbcTokenStoreConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.PostgresTokenTableFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

/** Проверка протокола хранения и восстановления до подключения прикладного обработчика. */
@Testcontainers
@Timeout(90)
class ItAxonRecoveryTest {
    @Container
    static final GenericContainer<?> AXON = new GenericContainer<>("axoniq/axonserver:2026.0.0")
            .withEnv("AXONIQ_AXONSERVER_STANDALONEDCB", "true").withExposedPorts(8124);
    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18.6-alpine").withPassword(id());

    @org.junit.jupiter.api.BeforeAll
    static void awaitDcbContext() {
        // Порт gRPC открывается раньше, чем появляется группа репликации default.
        var probe = client(AXON.getHost(), AXON.getMappedPort(8124));
        try {
            org.awaitility.Awaitility.await().atMost(45, SECONDS).ignoreException(ExecutionException.class)
                    .until(() -> probe.connect("default").dcbEventChannel().head().get(5, SECONDS) != null);
        } finally {
            probe.shutdown();
        }
    }

    private static String id() { return UUID.randomUUID().toString(); }

    private static AxonServerConnectionFactory client(String host, int port) {
        return AxonServerConnectionFactory.forClient("recovery", id())
                .routingServers(new ServerAddress(host, port)).build();
    }

    private static Tag tag(String key, String value) {
        return Tag.newBuilder().setKey(ByteString.copyFromUtf8(key)).setValue(ByteString.copyFromUtf8(value)).build();
    }

    private static Criterion criterion(Tag tag) {
        return Criterion.newBuilder().setTagsAndNames(TagsAndNamesCriterion.newBuilder().addTag(tag)).build();
    }

    private static ConsistencyCondition condition(long marker, Tag... tags) {
        var condition = ConsistencyCondition.newBuilder().setConsistencyMarker(marker);
        for (Tag tag : tags) condition.addCriterion(criterion(tag));
        return condition.build();
    }

    private static TaggedEvent event(String name, String payload, Tag... tags) {
        return TaggedEvent.newBuilder().addAllTag(List.of(tags)).setEvent(Event.newBuilder()
                .setIdentifier(id()).setTimestamp(System.currentTimeMillis()).setName(name).setVersion("1")
                .setPayload(ByteString.copyFromUtf8(payload))).build();
    }

    private record History(List<Event> events, long marker) {
        String accepted() { return events.getFirst().getPayload().toStringUtf8(); }
    }

    private static History load(DcbEventChannel channel, Tag key) throws Exception {
        var events = new ArrayList<Event>();
        try (var stream = channel.source(SourceEventsRequest.newBuilder().addCriterion(criterion(key)).build())) {
            while (true) {
                var entry = stream.nextIfAvailable(10, SECONDS);
                assertNotNull(entry, "Не получен маркер DCB");
                if (entry.hasConsistencyMarker()) return new History(events, entry.getConsistencyMarker());
                if (entry.hasEvent()) events.add(entry.getEvent().getEvent());
            }
        }
    }

    private record Result(int status, String operation) {}

    private static Result accept(DcbEventChannel channel, long marker, Tag key, String device, String version) throws Exception {
        Tag target = tag("device", device);
        String operation = id();
        try {
            channel.append(condition(marker, key, target), event("UpdateAccepted", operation + ";" + device + ";" + version,
                    key, target)).get(15, SECONDS);
            return new Result(202, operation);
        } catch (ExecutionException conflict) {
            if (!conflict.getCause().getMessage().contains("ConsistencyConditionException")) throw conflict;
            var existing = load(channel, key);
            if (!existing.events().isEmpty()) {
                String[] values = existing.accepted().split(";", -1);
                if (values[1].equals(device) && values[2].equals(version)) return new Result(202, values[0]);
            }
            if (existing.events().isEmpty() && load(channel, target).events().isEmpty()) throw conflict;
            return new Result(409, null);
        }
    }

    @Test
    void givenTwoClients_whenUsingSameMarker_thenOnlyIdenticalRetryReturnsOriginalId() throws Exception {
        var first = client(AXON.getHost(), AXON.getMappedPort(8124));
        var second = client(AXON.getHost(), AXON.getMappedPort(8124));
        try {
            var a = first.connect("default").dcbEventChannel();
            var b = second.connect("default").dcbEventChannel();
            long marker = a.head().get(20, SECONDS).getSequence();
            assertEquals(marker, b.head().get(20, SECONDS).getSequence());
            Tag key = tag("key", id());
            String device = id();
            Result accepted = accept(a, marker, key, device, "1.2");
            assertEquals(202, accepted.status());
            assertEquals(accepted, accept(b, marker, key, device, "1.2"));
            assertEquals(409, accept(b, marker, key, device, "1.3").status());
            assertEquals(409, accept(b, marker, key, id(), "1.2").status());
            assertEquals(409, accept(b, marker, tag("key", id()), device, "1.2").status());
            assertEquals(1, load(b, key).events().size());
        } finally {
            first.shutdown();
            second.shutdown();
        }
    }

    private static JdbcTokenStore store(String url, String user, String password) {
        var source = new PGSimpleDataSource();
        source.setURL(url);
        source.setUser(user);
        source.setPassword(password);
        return new JdbcTokenStore(new JdbcTransactionalExecutorProvider(source), new JacksonConverter(),
                JdbcTokenStoreConfiguration.DEFAULT);
    }

    private static Process start(String role, String processor, String endpoint) throws Exception {
        var child = new ProcessBuilder(System.getProperty("java.home") + "/bin/java", "-cp",
                System.getProperty("worker.cp"), Worker.class.getName(), role, processor, endpoint,
                AXON.getHost(), AXON.getMappedPort(8124).toString()).redirectError(ProcessBuilder.Redirect.INHERIT);
        child.environment().clear();
        if (role.equals("worker")) {
            child.environment().put("LAB_URL", POSTGRES.getJdbcUrl());
            child.environment().put("LAB_USER", POSTGRES.getUsername());
            child.environment().put("LAB_PASSWORD", POSTGRES.getPassword());
        }
        return child.start();
    }

    public static class Worker {
        public static void main(String[] args) throws Exception {
            var factory = client(args[3], Integer.parseInt(args[4]));
            try {
                var channel = factory.connect("default").dcbEventChannel();
                if (args[0].equals("api")) serve(channel);
                else resume(channel, args[1], args[2]);
            } finally {
                factory.shutdown();
            }
        }

        private static void serve(DcbEventChannel channel) throws Exception {
            var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/api/v1/devices/", exchange -> {
                try (exchange) {
                    var device = exchange.getRequestURI().getPath().split("/")[4];
                    var version = new String(exchange.getRequestBody().readAllBytes(), UTF_8);
                    var key = tag("key", exchange.getRequestHeaders().getFirst("Idempotency-Key"));
                    long marker = channel.head().get(20, SECONDS).getSequence();
                    Result result = accept(channel, marker, key, device, version);
                    exchange.getResponseHeaders().set("Location", "/api/v1/agent-updates/" + result.operation());
                    exchange.sendResponseHeaders(result.status(), -1);
                } catch (Exception error) {
                    throw new IllegalStateException(error);
                }
            });
            server.start();
            System.out.println("PORT=" + server.getAddress().getPort());
            new CountDownLatch(1).await();
        }

        private static void resume(DcbEventChannel channel, String processor, String endpoint) throws Exception {
            var tokens = store(System.getenv("LAB_URL"), System.getenv("LAB_USER"), System.getenv("LAB_PASSWORD"));
            var token = (GlobalSequenceTrackingToken) tokens.fetchToken(processor, 0, null).get(10, SECONDS);
            try {
                Tag key = tag("key", processor);
                var state = load(channel, key);
                String step = state.accepted().split(";")[0] + ":SET";
                var request = HttpRequest.newBuilder(URI.create(endpoint + "/" + step)).timeout(java.time.Duration.ofSeconds(5));
                if (state.events().size() == 1) {
                    assertEquals(0, token.getGlobalIndex());
                    channel.append(condition(state.marker(), key), event("AttemptStarted", step, key)).get(10, SECONDS);
                    request.POST(HttpRequest.BodyPublishers.ofString(state.accepted()));
                } else {
                    assertEquals("AttemptStarted", state.events().getLast().getName());
                    assertEquals(step, state.events().getLast().getPayload().toStringUtf8());
                    request.GET();
                }
                var response = HttpClient.newHttpClient().send(request.build(), HttpResponse.BodyHandlers.discarding());
                assertEquals(202, response.statusCode());
                tokens.storeToken(new GlobalSequenceTrackingToken(state.marker()), processor, 0, null).get(10, SECONDS);
            } finally {
                tokens.releaseClaim(processor, 0, null).get(10, SECONDS);
            }
        }
    }

    @Test
    void givenAcceptedUpdate_whenProcessDiesBeforeSet_thenResumeOnceAndReconcile() throws Exception {
        String processor = id(), device = id(), version = "2.14.7-rc.9";
        var tokens = store(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        tokens.createSchema(PostgresTokenTableFactory.INSTANCE);
        tokens.initializeTokenSegments(processor, 1, new GlobalSequenceTrackingToken(0), null).get(10, SECONDS);
        var calls = new CopyOnWriteArrayList<String>();
        var owner = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        owner.createContext("/set", exchange -> {
            try (exchange) {
                calls.add(exchange.getRequestMethod() + " " + exchange.getRequestURI() + " "
                        + new String(exchange.getRequestBody().readAllBytes(), UTF_8));
                exchange.sendResponseHeaders(202, -1);
            }
        });
        owner.start();
        var factory = client(AXON.getHost(), AXON.getMappedPort(8124));
        var api = start("api", processor, "");
        try {
            var port = api.inputReader().lines().filter(line -> line.startsWith("PORT=")).findFirst().orElseThrow().substring(5);
            var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/v1/devices/" + device + "/agent-updates"))
                    .header("Idempotency-Key", processor).timeout(java.time.Duration.ofSeconds(30))
                    .POST(HttpRequest.BodyPublishers.ofString(version)).build();
            var response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.discarding());
            assertEquals(202, response.statusCode());
            String operation = response.headers().firstValue("Location").orElseThrow().replace("/api/v1/agent-updates/", "");
            api.destroyForcibly().waitFor();
            var channel = factory.connect("default").dcbEventChannel();
            Tag key = tag("key", processor);
            var before = load(channel, key);
            assertEquals(1, before.events().size());
            assertEquals("UpdateAccepted", before.events().getFirst().getName());
            String payload = operation + ";" + device + ";" + version;
            assertEquals(payload, before.accepted());
            assertTrue(calls.isEmpty());
            for (int i = 0; i < 2; i++) {
                var worker = start("worker", processor, "http://127.0.0.1:" + owner.getAddress().getPort() + "/set");
                try {
                    assertTrue(worker.waitFor(30, SECONDS));
                    assertEquals(0, worker.exitValue());
                } finally {
                    if (worker.isAlive()) worker.destroyForcibly();
                }
                var token = (GlobalSequenceTrackingToken) tokens.fetchToken(processor, 0, null).get(10, SECONDS);
                tokens.releaseClaim(processor, 0, null).get(10, SECONDS);
                assertEquals(i == 0 ? before.marker() : load(channel, key).marker(), token.getGlobalIndex());
            }
            assertEquals(List.of("POST /set/" + operation + ":SET " + payload, "GET /set/" + operation + ":SET "), calls);
            assertEquals(2, load(channel, key).events().size());
        } finally {
            if (api.isAlive()) api.destroyForcibly();
            owner.stop(0);
            factory.shutdown();
        }
    }
}
