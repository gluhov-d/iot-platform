package com.github.gluhov.iotplatform.orchestrator.it;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.AxonOperationStore;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.SagaWorker;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.*;
import io.axoniq.axonserver.connector.AxonServerConnectionFactory;
import io.axoniq.axonserver.connector.event.DcbEventChannel;
import io.axoniq.axonserver.connector.impl.ServerAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** Реальная проверка атомарности и повторного чтения операций через Axon Server DCB. */
@Testcontainers
@Timeout(90)
class ItAxonOperationStoreTest {
    @Container
    static final GenericContainer<?> AXON = new GenericContainer<>("axoniq/axonserver:2026.0.0")
            .withEnv("AXONIQ_AXONSERVER_STANDALONEDCB", "true").withExposedPorts(8124);

    private static String id() { return UUID.randomUUID().toString(); }

    private static AxonServerConnectionFactory client() {
        return AxonServerConnectionFactory.forClient("operation-store-it", id())
                .routingServers(new ServerAddress(AXON.getHost(), AXON.getMappedPort(8124))).build();
    }

    @org.junit.jupiter.api.BeforeAll
    static void awaitContext() {
        var probe = client();
        try {
            org.awaitility.Awaitility.await().atMost(45, TimeUnit.SECONDS).ignoreException(java.util.concurrent.ExecutionException.class)
                    .until(() -> probe.connect("default").dcbEventChannel().head().get(5, TimeUnit.SECONDS) != null);
        } finally { probe.shutdown(); }
    }

    private static AxonOperationStore store(DcbEventChannel channel) {
        return new AxonOperationStore(channel, new ObjectMapper(), java.time.Duration.ofSeconds(10), java.time.Duration.ofMillis(20));
    }

    private static String traceparent() {
        return "00-" + UUID.randomUUID().toString().replace("-", "") + "-" + id().replace("-", "").substring(0, 16) + "-01";
    }

    @Test
    void givenAcceptedEvents_whenPaged_thenReturnsOrderedUniqueOperationsAcrossDevices() {
        var factory = client();
        try {
            var journal = store(factory.connect("default").dcbEventChannel());
            String deviceOne = id(), deviceTwo = id(), repeatedKey = id();
            long previous = journal.pending(-1, 1000).stream().mapToLong(AxonOperationStore.Pending::position).max().orElse(-1);
            Instant deadline = Instant.now().plusSeconds(60);
            UUID first = journal.accept("issuer", "subject", repeatedKey, deviceOne, "2.14.7", traceparent(), deadline);
            long firstPosition = journal.pending(previous, 1).getFirst().position();
            assertEquals(first, journal.accept("issuer", "subject", repeatedKey, deviceOne, "2.14.7", traceparent(), deadline));
            UUID second = journal.accept("issuer", "subject", id(), deviceTwo, "2.14.8", traceparent(), deadline);

            var pageOne = journal.pending(previous, 1);
            var pageTwo = journal.pending(pageOne.getFirst().position(), 10);
            assertEquals(1, pageOne.size());
            assertEquals(first, pageOne.getFirst().operationId());
            assertTrue(pageOne.getFirst().position() > previous);
            assertEquals(1, pageTwo.size());
            assertTrue(pageTwo.getFirst().position() > pageOne.getFirst().position());
            assertEquals(second, pageTwo.getFirst().operationId());
            assertEquals(firstPosition, pageOne.getFirst().position());
            assertTrue(journal.pending(pageTwo.getFirst().position(), 10).isEmpty());
        } finally { factory.shutdown(); }
    }

    @Test
    void givenLostResponses_whenWorkerRecreated_thenOnlyLookupAndNeverRepeatWrites() {
        var factory = client();
        try {
            var channel = factory.connect("default").dcbEventChannel();
            var journal = store(channel);
            String device = id(), key = id(), trace = traceparent();
            var deadline = Instant.now().plusSeconds(60);
            var operation = journal.accept("issuer", "subject", key, device, "2.14.7", trace, deadline);
            var calls = new java.util.ArrayList<String>();
            for (int i = 0; i < 6; i++) {
                new SagaWorker(store(channel), (attempt, lookup) -> {
                    calls.add(attempt.step() + (lookup ? "?" : "!"));
                    assertEquals(trace, attempt.accepted().traceparent());
                    if (attempt.step() != Step.SET) assertEquals("router-1", attempt.routerId());
                    if (attempt.step() == Step.EVENT) assertEquals("cmd-1", attempt.commandId());
                    return new SagaWorker.Reply(lookup ? Outcome.CONFIRMED : Outcome.UNKNOWN,
                            attempt.step() == Step.SET ? "router-1" : null, null,
                            attempt.step() == Step.CREATE ? "cmd-1" : null);
                }).advance(operation, Instant.now());
            }
            assertEquals(java.util.List.of("SET!", "SET?", "CREATE!", "CREATE?", "EVENT!", "EVENT?"), calls);
            assertEquals("SUCCEEDED", journal.state(operation).status());
            assertNotEquals(operation, journal.accept("issuer", "subject", id(), device, "3", trace, deadline));
            assertEquals(operation, journal.accept("issuer", "subject", key, device, "2.14.7", trace, deadline));
        } finally { factory.shutdown(); }
    }

    @Test
    void givenLostSet_whenDeadlineExpires_thenManualReviewKeepsDeviceBusy() {
        var factory = client();
        try {
            var journal = store(factory.connect("default").dcbEventChannel());
            String device = id();
            var deadline = Instant.now().plusSeconds(30);
            var operation = journal.accept("issuer", "subject", id(), device, "v", traceparent(), deadline);
            int before = journal.manualReviews();
            var worker = new SagaWorker(journal, (attempt, lookup) -> {
                throw new IllegalStateException("обрыв после начала попытки");
            });
            assertThrows(IllegalStateException.class, () -> worker.advance(operation, Instant.now()));
            worker.advance(operation, deadline);
            assertEquals("MANUAL_REVIEW", journal.state(operation).status());
            assertEquals(before + 1, store(factory.connect("default").dcbEventChannel()).manualReviews());
            assertThrows(AxonOperationStore.Conflict.class,
                    () -> journal.accept("issuer", "subject", id(), device, "v", traceparent(), deadline));
        } finally { factory.shutdown(); }
    }

    @Test
    void givenManualReview_whenOperatorConfirmsReconciliation_thenReleaseOnlyOnce() {
        var factory = client();
        try {
            var journal = store(factory.connect("default").dcbEventChannel());
            String device = id(), key = id();
            var deadline = Instant.now().plusSeconds(60);
            var op = journal.accept("iss", "sub", key, device, "2", traceparent(), deadline);
            assertThrows(AxonOperationStore.Conflict.class, () -> journal.resolveManually(op, device, "ops", "INC-1"));
            var worker = new SagaWorker(journal, (s, lookup) -> fail("запись после срока"));
            worker.advance(op, deadline);
            int count = journal.manualReviews();
            assertThrows(AxonOperationStore.Conflict.class, () -> journal.resolveManually(op, id(), "ops", "INC-1"));
            journal.resolveManually(op, device, "ops", "INC-1");
            assertThrows(AxonOperationStore.Conflict.class, () -> journal.resolveManually(op, device, "ops", "INC-2"));
            worker.advance(op, deadline.plusSeconds(1));
            assertEquals("RESOLVED_MANUALLY", journal.state(op).status());
            assertEquals(count - 1, journal.manualReviews());
            assertEquals(op, journal.accept("iss", "sub", key, device, "2", traceparent(), deadline));
            assertNotEquals(op, journal.accept("iss", "sub", id(), device, "3", traceparent(), deadline));
        } finally { factory.shutdown(); }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(Step.class)
    void givenLostReply_whenWorkerRecreated_thenOnlyLookupBeforeOriginalDeadline(Step target) {
        var factory = client();
        try {
            var channel = factory.connect("default").dcbEventChannel();
            var journal = store(channel);
            var now = Instant.ofEpochMilli(System.currentTimeMillis());
            var deadline = now.plusSeconds(60);
            for (boolean restart : new boolean[]{false, true}) {
                for (boolean expires : new boolean[]{false, true}) {
                    var op = journal.accept("issuer", "sub", id(), id(), "2", traceparent(), deadline);
                    var calls = new java.util.ArrayList<Boolean>();
                    SagaWorker.Owner owner = (s, lookup) -> {
                        if (s.step() == target) {
                            calls.add(lookup);
                            if (!lookup && restart) throw new IllegalStateException("сбой до сохранения ответа");
                            if (calls.size() < 3) return new SagaWorker.Reply(Outcome.UNKNOWN, null, null, null);
                        }
                        var reject = s.step() == Step.EVENT && (target == Step.CANCEL || target == Step.RESTORE);
                        return new SagaWorker.Reply(reject ? Outcome.REJECTED : Outcome.CONFIRMED, "router", null, "cmd");
                    };
                    var worker = new SagaWorker(journal, owner);
                    for (int i = 0; i < 5 && journal.state(op).step() != target; i++) worker.advance(op, now);
                    assertEquals(target, journal.state(op).step());
                    if (restart) assertThrows(IllegalStateException.class, () -> worker.advance(op, now));
                    else worker.advance(op, now);
                    var resumed = restart ? new SagaWorker(store(channel), owner) : worker;
                    resumed.advance(op, now.plusSeconds(1));
                    assertEquals(java.util.List.of(false, true), calls);
                    assertEquals(deadline, journal.state(op).accepted().deadline());
                    resumed.advance(op, expires ? deadline : now.plusSeconds(2));
                    var result = journal.state(op);
                    if (expires) {
                        assertEquals("MANUAL_REVIEW", result.status());
                        assertEquals(2, calls.size());
                    } else {
                        assertEquals(java.util.List.of(false, true, true), calls);
                        assertEquals(switch (target) {
                            case SET -> "CREATE_PENDING";
                            case CREATE -> "EVENT_PENDING";
                            case EVENT -> "SUCCEEDED";
                            case CANCEL -> "RESTORE_PENDING";
                            case RESTORE -> "ROLLED_BACK";
                        }, result.status());
                        if (target == Step.CREATE) assertEquals("cmd", result.commandId());
                    }
                }
            }
        } finally { factory.shutdown(); }
    }

    @Test
    void givenSameKey_whenTwoClientsAcceptConcurrently_thenReturnSameOperation() throws Exception {
        var firstFactory = client();
        var secondFactory = client();
        try {
            DcbEventChannel firstChannel = firstFactory.connect("default").dcbEventChannel();
            DcbEventChannel secondChannel = secondFactory.connect("default").dcbEventChannel();
            var first = store(firstChannel);
            var second = store(secondChannel);
            String key = id(), device = id(), trace = traceparent();
            Instant deadline = Instant.now().plusSeconds(60);
            var gate = new java.util.concurrent.CountDownLatch(1);
            var pool = Executors.newFixedThreadPool(2);
            try {
                Callable<UUID> a = () -> { gate.await(); return first.accept("issuer", "subject", key, device, "2.14.7", trace, deadline); };
                Callable<UUID> b = () -> { gate.await(); return second.accept("issuer", "subject", key, device, "2.14.7", trace, deadline); };
                var one = pool.submit(a); var two = pool.submit(b); gate.countDown();
                assertEquals(one.get(30, TimeUnit.SECONDS), two.get(30, TimeUnit.SECONDS));
                assertTrue(first.accepted(one.get()).isPresent());
            } finally { pool.shutdownNow(); }
        } finally { firstFactory.shutdown(); secondFactory.shutdown(); }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"same", "other-key", "other-device", "other-version"})
    void givenTwoFreeReads_whenAppendsRace_thenResolveWinnerWithoutSecondAcceptance(String scenario) throws Exception {
        var firstFactory = client();
        var secondFactory = client();
        var pool = Executors.newFixedThreadPool(2);
        var ready = new java.util.concurrent.CountDownLatch(2);
        var release = new java.util.concurrent.CountDownLatch(1);
        try {
            var firstChannel = firstFactory.connect("default").dcbEventChannel();
            var secondChannel = secondFactory.connect("default").dcbEventChannel();
            var first = store(gatedAppend(firstChannel, ready, release));
            var second = store(gatedAppend(secondChannel, ready, release));
            var reader = store(firstChannel);
            String key = id(), device = id(), trace = traceparent();
            String otherKey = scenario.equals("other-key") ? id() : key;
            String otherDevice = scenario.equals("other-device") ? id() : device;
            String otherVersion = scenario.equals("other-version") ? "3" : "2";
            Instant deadline = Instant.now().plusSeconds(60);
            long previous = reader.pending(-1, 10000).stream().mapToLong(AxonOperationStore.Pending::position).max().orElse(-1);
            Callable<UUID> a = () -> acceptOrConflict(first, key, device, "2", trace, deadline);
            Callable<UUID> b = () -> acceptOrConflict(second, otherKey, otherDevice, otherVersion, trace, deadline);
            var one = pool.submit(a);
            var two = pool.submit(b);
            assertTrue(ready.await(20, TimeUnit.SECONDS), "оба экземпляра должны прочитать до первого append");
            release.countDown();
            var firstResult = one.get(30, TimeUnit.SECONDS);
            var secondResult = two.get(30, TimeUnit.SECONDS);
            if (scenario.equals("same")) {
                assertNotNull(firstResult);
                assertEquals(firstResult, secondResult);
            } else {
                assertNotEquals(firstResult == null, secondResult == null, "должен победить ровно один запрос");
            }
            UUID winner = firstResult != null ? firstResult : secondResult;
            assertEquals(1, reader.pending(previous, 100).stream().filter(p -> p.operationId().equals(winner)).count());
            assertEquals(1, reader.pending(previous, 100).size(), "в журнале допускается только одна новая операция");
            var accepted = reader.accepted(winner).orElseThrow();
            String winningKey = firstResult != null ? key : otherKey;
            assertEquals(winner, reader.accept("issuer", "subject", winningKey, accepted.deviceId(),
                    accepted.targetVersion(), trace, deadline));
        } finally {
            release.countDown();
            pool.shutdownNow();
            firstFactory.shutdown();
            secondFactory.shutdown();
        }
    }

    private static UUID acceptOrConflict(AxonOperationStore store, String key, String device, String version,
                                         String trace, Instant deadline) {
        try { return store.accept("issuer", "subject", key, device, version, trace, deadline); }
        catch (AxonOperationStore.Conflict expected) { return null; }
    }

    private static DcbEventChannel gatedAppend(DcbEventChannel channel, java.util.concurrent.CountDownLatch ready,
                                               java.util.concurrent.CountDownLatch release) {
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        return (DcbEventChannel) java.lang.reflect.Proxy.newProxyInstance(DcbEventChannel.class.getClassLoader(),
                new Class<?>[]{DcbEventChannel.class}, (proxy, method, args) -> {
                    if (method.getName().equals("append")) {
                        ready.countDown();
                        if (!release.await(25, TimeUnit.SECONDS)) throw new IllegalStateException("append barrier timed out");
                    }
                    if (method.getName().equals("source") && reads.incrementAndGet() == 2) {
                        @SuppressWarnings("unchecked")
                        var stale = (io.axoniq.axonserver.connector.ResultStream<io.axoniq.axonserver.grpc.event.dcb.SourceEventsResponse>)
                                org.mockito.Mockito.mock(io.axoniq.axonserver.connector.ResultStream.class);
                        org.mockito.Mockito.when(stale.nextIfAvailable(org.mockito.ArgumentMatchers.anyLong(),
                                org.mockito.ArgumentMatchers.any(TimeUnit.class))).thenReturn(
                                io.axoniq.axonserver.grpc.event.dcb.SourceEventsResponse.newBuilder().setConsistencyMarker(0).build());
                        return stale;
                    }
                    try { return method.invoke(channel, args); }
                    catch (java.lang.reflect.InvocationTargetException e) { throw e.getCause(); }
                });
    }

    @Test
    void givenActiveDevice_whenAnotherKeyIsUsed_thenConflict() throws Exception {
        var factory = client();
        try {
            var channel = factory.connect("default").dcbEventChannel();
            var store = store(channel);
            String device = id(), firstKey = id(), trace = traceparent();
            Instant deadline = Instant.now().plusSeconds(60);
            UUID accepted = store.accept("issuer", "subject", firstKey, device, "2.14.7", trace, deadline);
            assertThrows(AxonOperationStore.Conflict.class,
                    () -> store.accept("issuer", "subject", firstKey, device, "2.14.8", trace, deadline));
            assertThrows(AxonOperationStore.Conflict.class,
                    () -> store.accept("issuer", "subject", id(), device, "2.14.8", traceparent(), deadline));
            assertEquals(accepted, store.accept("issuer", "subject", firstKey, device, "2.14.7", traceparent(), deadline));
        } finally { factory.shutdown(); }
    }

    @Test
    void givenAcceptedKey_whenSameRequestChangesVersion_thenConflict() throws Exception {
        var factory = client();
        try {
            var store = store(factory.connect("default").dcbEventChannel());
            String key = id(), device = id(), trace = traceparent();
            Instant deadline = Instant.now().plusSeconds(60);
            UUID operation = store.accept("issuer", "subject", key, device, "2.14.7", trace, deadline);
            assertThrows(AxonOperationStore.Conflict.class,
                    () -> store.accept("issuer", "subject", key, device, "2.14.8", trace, deadline));
            var persisted = store.accepted(operation).orElseThrow();
            assertEquals(device, persisted.deviceId());
            assertEquals("2.14.7", persisted.targetVersion());
            assertEquals(deadline, persisted.deadline());
            assertEquals(trace, persisted.traceparent());
        } finally { factory.shutdown(); }
    }

    @Test
    void givenAcceptedOperation_whenReadByAnotherStoreInstance_thenReturnPersistedData() throws Exception {
        var firstFactory = client();
        var secondFactory = client();
        try {
            var first = store(firstFactory.connect("default").dcbEventChannel());
            var second = store(secondFactory.connect("default").dcbEventChannel());
            String device = id(), trace = traceparent();
            Instant deadline = Instant.now().plusSeconds(60);
            UUID operation = first.accept("issuer", "subject", id(), device, "3.0.1", trace, deadline);
            var persisted = second.accepted(operation).orElseThrow();
            assertEquals(device, persisted.deviceId());
            assertEquals("3.0.1", persisted.targetVersion());
            assertEquals(deadline, persisted.deadline());
            assertEquals(trace, persisted.traceparent());
        } finally { firstFactory.shutdown(); secondFactory.shutdown(); }
    }
}
