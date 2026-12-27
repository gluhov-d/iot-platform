package com.github.gluhov.iotplatform.orchestrator.adapter.out.axon;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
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

        var accepted = new AxonOperationStore.Accepted(ID, "issuer", "subject", "key", "hash", "d-1", "2.0", null,
                NOW.plusSeconds(3600));
        var initial = new AxonOperationStore.State(accepted, Step.EVENT, false, "r-1", "1.0", "cmd-1", 123L, "EVENT_PENDING", null);
        var current = new AtomicReference<>(initial);
        var journal = mock(AxonOperationStore.class);
        when(journal.snapshot(ID)).thenAnswer(invocation -> new AxonOperationStore.Snapshot(current.get(), 0));
        when(journal.record(any(), any(), anyString(), anyBoolean())).thenAnswer(invocation -> {
            current.set(invocation.getArgument(1));
            return true;
        });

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
}
