package com.github.gluhov.iotplatform.orchestrator.adapter.out.axon;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.grpc.RouterSagaClient;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.http.HttpSagaClient;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.Outcome;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.Step;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

/** Отказ до отправки на EVENT (breaker открыт) ведёт NEW → CANCEL → RESTORE, а не к поиску до MANUAL_REVIEW. */
class SagaWorkerRefusalTest {
    private static final Instant NOW = Instant.parse("2100-01-01T00:00:00Z");
    private static final UUID ID = UUID.fromString("536cc086-950f-4a87-a8df-12bed7f93c21");

    @Test
    void givenBreakerOpenOnEvent_whenCommandNew_thenCancelThenRestoreApplied() {
        var http = mock(HttpSagaClient.class);
        var router = mock(RouterSagaClient.class);
        var breakerOpen = CallNotPermittedException.createCallNotPermittedException(CircuitBreaker.ofDefaults("event-service"));
        when(http.event(any(), anyString(), anyString(), anyString(), anyLong(), any(), anyBoolean()))
                .thenReturn(Mono.error(breakerOpen));
        when(router.cancel(eq("cmd-1"), isNull(), eq(false)))
                .thenReturn(Mono.just(new RouterSagaClient.Result(Outcome.CONFIRMED, "cmd-1")));
        when(http.change(eq(ID), eq("d-1"), eq(ID + ":agent-restore"), isNull(), isNull(), eq(false)))
                .thenReturn(Mono.just(new HttpSagaClient.Result(Outcome.CONFIRMED, null, null)));

        var current = new AtomicReference<>(pending(Step.EVENT, false, "EVENT_PENDING"));
        var journal = journal(current);

        var worker = new SagaWorker(journal, new SagaOwners(http, router), null, Clock.fixed(NOW, ZoneOffset.UTC));
        worker.advance(ID, NOW);
        assertThat(current.get().step()).isEqualTo(Step.CANCEL);
        assertThat(current.get().status()).isEqualTo("CANCEL_PENDING");
        worker.advance(ID, NOW);
        assertThat(current.get().step()).isEqualTo(Step.RESTORE);
        assertThat(current.get().status()).isEqualTo("RESTORE_PENDING");
        worker.advance(ID, NOW);
        assertThat(current.get().status()).isEqualTo("ROLLED_BACK");

        verify(http).event(eq(ID), eq("d-1"), eq("2.0"), eq("cmd-1"), eq(123L), isNull(), eq(false));
        verify(router).cancel("cmd-1", null, false);
        verify(http).change(eq(ID), eq("d-1"), eq(ID + ":agent-restore"), isNull(), isNull(), eq(false));
    }

    @Test
    void givenBreakerOpenOnSetSend_whenNotStarted_thenFailed() {
        var http = mock(HttpSagaClient.class);
        var router = mock(RouterSagaClient.class);
        var breakerOpen = CallNotPermittedException.createCallNotPermittedException(CircuitBreaker.ofDefaults("device-service"));
        when(http.change(eq(ID), eq("d-1"), eq(ID + ":agent-set"), eq("2.0"), isNull(), eq(false)))
                .thenReturn(Mono.error(breakerOpen));
        var current = new AtomicReference<>(pending(Step.SET, false, "SET_PENDING"));
        var journal = journal(current);

        var worker = new SagaWorker(journal, new SagaOwners(http, router), null, Clock.fixed(NOW, ZoneOffset.UTC));
        worker.advance(ID, NOW);

        assertThat(current.get().step()).isEqualTo(Step.SET);
        assertThat(current.get().status()).isEqualTo("FAILED");
        verify(http).change(eq(ID), eq("d-1"), eq(ID + ":agent-set"), eq("2.0"), isNull(), eq(false));
    }

    @Test
    void givenBreakerOpenOnSetLookup_whenAccepted_thenKeepPendingAndContinueToCreateOnNextLookup() {
        var http = mock(HttpSagaClient.class);
        var router = mock(RouterSagaClient.class);
        var breakerOpen = CallNotPermittedException.createCallNotPermittedException(CircuitBreaker.ofDefaults("device-service"));
        when(http.change(eq(ID), eq("d-1"), eq(ID + ":agent-set"), eq("2.0"), isNull(), eq(true)))
                .thenReturn(Mono.error(breakerOpen),
                        Mono.just(new HttpSagaClient.Result(Outcome.CONFIRMED, "r-1", "1.0")));
        var current = new AtomicReference<>(pending(Step.SET, true, "SET_PENDING"));
        var journal = journal(current);

        var worker = new SagaWorker(journal, new SagaOwners(http, router), null, Clock.fixed(NOW, ZoneOffset.UTC));
        worker.advance(ID, NOW);

        assertThat(current.get().step()).isEqualTo(Step.SET);
        assertThat(current.get().status()).isEqualTo("SET_PENDING");
        verify(journal, never()).record(any(), any(), anyString(), anyBoolean());

        worker.advance(ID, NOW);

        assertThat(current.get().step()).isEqualTo(Step.CREATE);
        assertThat(current.get().status()).isEqualTo("CREATE_PENDING");
        verify(router, never()).create(any(), anyString(), anyString(), any(), anyBoolean());
    }

    @Test
    void givenBreakerOpenOnEventLookup_whenAccepted_thenKeepPendingWithoutCancelAndFinishOnNextLookup() {
        var http = mock(HttpSagaClient.class);
        var router = mock(RouterSagaClient.class);
        var breakerOpen = CallNotPermittedException.createCallNotPermittedException(CircuitBreaker.ofDefaults("event-service"));
        when(http.event(eq(ID), eq("d-1"), eq("2.0"), eq("cmd-1"), eq(123L), isNull(), eq(true)))
                .thenReturn(Mono.error(breakerOpen),
                        Mono.just(new HttpSagaClient.Result(Outcome.CONFIRMED, null, null)));
        var current = new AtomicReference<>(pending(Step.EVENT, true, "EVENT_PENDING"));
        var journal = journal(current);

        var worker = new SagaWorker(journal, new SagaOwners(http, router), null, Clock.fixed(NOW, ZoneOffset.UTC));
        worker.advance(ID, NOW);

        assertThat(current.get().step()).isEqualTo(Step.EVENT);
        assertThat(current.get().status()).isEqualTo("EVENT_PENDING");
        verify(journal, never()).record(any(), any(), anyString(), anyBoolean());
        verify(router, never()).cancel(any(), any(), anyBoolean());
        verify(http, never()).change(any(), any(), any(), any(), any(), anyBoolean());

        worker.advance(ID, NOW);

        assertThat(current.get().step()).isEqualTo(Step.EVENT);
        assertThat(current.get().status()).isEqualTo("SUCCEEDED");
        verify(router, never()).cancel(any(), any(), anyBoolean());
        verify(http, never()).change(any(), any(), any(), any(), any(), anyBoolean());
    }

    @Test
    void givenBreakerOpenOnCreateLookup_whenStarted_thenKeepPendingWithoutRestoreAndSendEventOnNextLookup() {
        var http = mock(HttpSagaClient.class);
        var router = mock(RouterSagaClient.class);
        var breakerOpen = CallNotPermittedException.createCallNotPermittedException(CircuitBreaker.ofDefaults("router-manager"));
        when(router.create(ID, "r-1", "2.0", null, true))
                .thenReturn(Mono.error(breakerOpen),
                        Mono.just(new RouterSagaClient.Result(Outcome.CONFIRMED, "cmd-1")));
        var current = new AtomicReference<>(pending(Step.CREATE, true, "CREATE_PENDING"));
        var journal = journal(current);

        var worker = new SagaWorker(journal, new SagaOwners(http, router), null, Clock.fixed(NOW, ZoneOffset.UTC));
        worker.advance(ID, NOW);

        assertThat(current.get().step()).isEqualTo(Step.CREATE);
        assertThat(current.get().status()).isEqualTo("CREATE_PENDING");
        verify(journal, never()).record(any(), any(), anyString(), anyBoolean());
        verify(http, never()).change(any(), any(), any(), any(), any(), anyBoolean());

        worker.advance(ID, NOW);

        assertThat(current.get().step()).isEqualTo(Step.EVENT);
        assertThat(current.get().status()).isEqualTo("EVENT_PENDING");
        verify(http, never()).change(any(), any(), any(), any(), any(), anyBoolean());
    }

    @Test
    void givenBreakerOpenOnCancelLookup_whenStarted_thenKeepPendingWithoutRestoreAndRestoreOnNextLookup() {
        var http = mock(HttpSagaClient.class);
        var router = mock(RouterSagaClient.class);
        var breakerOpen = CallNotPermittedException.createCallNotPermittedException(CircuitBreaker.ofDefaults("router-manager"));
        when(router.cancel("cmd-1", null, true))
                .thenReturn(Mono.error(breakerOpen),
                        Mono.just(new RouterSagaClient.Result(Outcome.CONFIRMED, "cmd-1")));
        var current = new AtomicReference<>(pending(Step.CANCEL, true, "CANCEL_PENDING"));
        var journal = journal(current);

        var worker = new SagaWorker(journal, new SagaOwners(http, router), null, Clock.fixed(NOW, ZoneOffset.UTC));
        worker.advance(ID, NOW);

        assertThat(current.get().step()).isEqualTo(Step.CANCEL);
        assertThat(current.get().status()).isEqualTo("CANCEL_PENDING");
        verify(journal, never()).record(any(), any(), anyString(), anyBoolean());
        verify(http, never()).change(any(), any(), any(), any(), any(), anyBoolean());

        worker.advance(ID, NOW);

        assertThat(current.get().step()).isEqualTo(Step.RESTORE);
        assertThat(current.get().status()).isEqualTo("RESTORE_PENDING");
        verify(http, never()).change(any(), any(), any(), any(), any(), anyBoolean());
    }

    @Test
    void givenBreakerOpenOnRestoreLookup_whenStarted_thenKeepPendingAndRollBackOnNextLookup() {
        var http = mock(HttpSagaClient.class);
        var router = mock(RouterSagaClient.class);
        var breakerOpen = CallNotPermittedException.createCallNotPermittedException(CircuitBreaker.ofDefaults("device-service"));
        when(http.change(eq(ID), eq("d-1"), eq(ID + ":agent-restore"), isNull(), isNull(), eq(true)))
                .thenReturn(Mono.error(breakerOpen),
                        Mono.just(new HttpSagaClient.Result(Outcome.CONFIRMED, null, null)));
        var current = new AtomicReference<>(pending(Step.RESTORE, true, "RESTORE_PENDING"));
        var journal = journal(current);

        var worker = new SagaWorker(journal, new SagaOwners(http, router), null, Clock.fixed(NOW, ZoneOffset.UTC));
        worker.advance(ID, NOW);

        assertThat(current.get().step()).isEqualTo(Step.RESTORE);
        assertThat(current.get().status()).isEqualTo("RESTORE_PENDING");
        verify(journal, never()).record(any(), any(), anyString(), anyBoolean());
        verify(router, never()).cancel(any(), any(), anyBoolean());

        worker.advance(ID, NOW);

        assertThat(current.get().step()).isEqualTo(Step.RESTORE);
        assertThat(current.get().status()).isEqualTo("ROLLED_BACK");
        verify(router, never()).cancel(any(), any(), anyBoolean());
    }

    private static AxonOperationStore journal(AtomicReference<AxonOperationStore.State> current) {
        var journal = mock(AxonOperationStore.class);
        when(journal.snapshot(ID)).thenAnswer(invocation -> new AxonOperationStore.Snapshot(current.get(), 0));
        when(journal.record(any(), any(), anyString(), anyBoolean())).thenAnswer(invocation -> {
            current.set(invocation.getArgument(1));
            return true;
        });
        return journal;
    }

    private static AxonOperationStore.State pending(Step step, boolean started, String status) {
        var accepted = new AxonOperationStore.Accepted(ID, "issuer", "subject", "key", "hash", "d-1", "2.0", null,
                NOW.plusSeconds(3600));
        return new AxonOperationStore.State(accepted, step, started, "r-1", "1.0", "cmd-1", 123L, status, null);
    }
}
