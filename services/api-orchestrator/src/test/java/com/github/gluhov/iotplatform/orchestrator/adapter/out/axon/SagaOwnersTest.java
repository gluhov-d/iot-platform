package com.github.gluhov.iotplatform.orchestrator.adapter.out.axon;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.grpc.RouterSagaClient;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.http.HttpSagaClient;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.*;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

class SagaOwnersTest {
    private static final UUID ID = UUID.fromString("536cc086-950f-4a87-a8df-12bed7f93c21");
    private static final String TRACE = "00-11111111111111111111111111111111-2222222222222222-01";

    @Test
    void setLookupUsesStableStepIdAndRestoresOwnerValues() {
        var http = mock(HttpSagaClient.class);
        var router = mock(RouterSagaClient.class);
        when(http.change(eq(ID), eq("d-1"), eq(ID + ":agent-set"), eq("2.0"), eq(TRACE), eq(true)))
                .thenReturn(Mono.just(new HttpSagaClient.Result(Outcome.CONFIRMED, "r-1", "1.0")));
        var owners = new SagaOwners(http, router);
        var reply = owners.invoke(state(Step.SET), true);
        assertThat(reply).isEqualTo(new SagaWorker.Reply(Outcome.CONFIRMED, "r-1", "1.0", null));
        verify(http).change(eq(ID), eq("d-1"), eq(ID + ":agent-set"), eq("2.0"), eq(TRACE), eq(true));
    }

    @Test
    void createUnknownOnSendAndFindsOnlyAfterAttemptStarted() {
        var http = mock(HttpSagaClient.class);
        var router = mock(RouterSagaClient.class);
        when(router.create(ID, "r-1", "2.0", TRACE, false))
                .thenReturn(Mono.just(new RouterSagaClient.Result(Outcome.UNKNOWN, null)));
        when(router.create(ID, "r-1", "2.0", TRACE, true))
                .thenReturn(Mono.just(new RouterSagaClient.Result(Outcome.CONFIRMED, "cmd-1")));
        var owners = new SagaOwners(http, router);
        assertThat(owners.invoke(state(Step.CREATE), false).outcome()).isEqualTo(Outcome.UNKNOWN);
        assertThat(owners.invoke(state(Step.CREATE), true).commandId()).isEqualTo("cmd-1");
        verify(router).create(ID, "r-1", "2.0", TRACE, false);
        verify(router).create(ID, "r-1", "2.0", TRACE, true);
    }

    @Test
    void eventUnknownRequiresLookupAndCancelRestoreAreConnected() {
        var http = mock(HttpSagaClient.class);
        var router = mock(RouterSagaClient.class);
        when(http.event(ID, "d-1", "2.0", "cmd-1", 123L, TRACE, true))
                .thenReturn(Mono.just(new HttpSagaClient.Result(Outcome.UNKNOWN, null, null)));
        when(router.cancel("cmd-1", TRACE, false))
                .thenReturn(Mono.just(new RouterSagaClient.Result(Outcome.CONFIRMED, "cmd-1")));
        when(http.change(eq(ID), eq("d-1"), eq(ID + ":agent-restore"), isNull(), eq(TRACE), eq(false)))
                .thenReturn(Mono.just(new HttpSagaClient.Result(Outcome.CONFIRMED, null, null)));
        var owners = new SagaOwners(http, router);
        assertThat(owners.invoke(state(Step.EVENT), true).outcome()).isEqualTo(Outcome.UNKNOWN);
        assertThat(owners.invoke(state(Step.CANCEL), false).outcome()).isEqualTo(Outcome.CONFIRMED);
        assertThat(owners.invoke(state(Step.RESTORE), false).outcome()).isEqualTo(Outcome.CONFIRMED);
    }

    @Test
    void clientExceptionDoesNotProveRejection() {
        var http = mock(HttpSagaClient.class);
        var router = mock(RouterSagaClient.class);
        when(http.change(any(), anyString(), anyString(), any(), any(), anyBoolean())).thenReturn(Mono.error(new RuntimeException("timeout")));
        var reply = new SagaOwners(http, router).invoke(state(Step.SET), false);
        assertThat(reply.outcome()).isEqualTo(Outcome.UNKNOWN);
        verify(http).change(ID, "d-1", ID + ":agent-set", "2.0", TRACE, false);
    }

    @Test
    void refusalBeforeSendIsRejectedForSetCreateEventAndUnknownForRestore() {
        var http = mock(HttpSagaClient.class);
        var router = mock(RouterSagaClient.class);
        var breakerOpen = io.github.resilience4j.circuitbreaker.CallNotPermittedException
                .createCallNotPermittedException(io.github.resilience4j.circuitbreaker.CircuitBreaker.ofDefaults("test"));
        var bulkheadFull = io.github.resilience4j.bulkhead.BulkheadFullException
                .createBulkheadFullException(io.github.resilience4j.bulkhead.Bulkhead.ofDefaults("test"));
        var noToken = new com.github.gluhov.iotplatform.orchestrator.config.OutboundPolicy.NotSentException(
                "no token", new RuntimeException("keycloak"));
        when(http.change(any(), anyString(), anyString(), any(), any(), anyBoolean())).thenReturn(Mono.error(breakerOpen));
        when(http.event(any(), anyString(), anyString(), anyString(), anyLong(), any(), anyBoolean()))
                .thenReturn(Mono.error(bulkheadFull));
        when(router.create(any(), anyString(), anyString(), any(), anyBoolean())).thenReturn(Mono.error(noToken));
        when(router.cancel(anyString(), any(), anyBoolean())).thenReturn(Mono.error(breakerOpen));
        var owners = new SagaOwners(http, router);
        assertThat(owners.invoke(state(Step.SET), false).outcome()).isEqualTo(Outcome.REJECTED);
        assertThat(owners.invoke(state(Step.CREATE), false).outcome()).isEqualTo(Outcome.REJECTED);
        assertThat(owners.invoke(state(Step.EVENT), false).outcome()).isEqualTo(Outcome.REJECTED);
        assertThat(owners.invoke(state(Step.CANCEL), false).outcome()).isEqualTo(Outcome.UNKNOWN);
        assertThat(owners.invoke(state(Step.RESTORE), false).outcome()).isEqualTo(Outcome.UNKNOWN);
    }

    @Test
    void lookupRefusalBeforeSendKeepsUnknownForAllSteps() {
        var http = mock(HttpSagaClient.class);
        var router = mock(RouterSagaClient.class);
        var breakerOpen = io.github.resilience4j.circuitbreaker.CallNotPermittedException
                .createCallNotPermittedException(io.github.resilience4j.circuitbreaker.CircuitBreaker.ofDefaults("test"));
        var bulkheadFull = io.github.resilience4j.bulkhead.BulkheadFullException
                .createBulkheadFullException(io.github.resilience4j.bulkhead.Bulkhead.ofDefaults("test"));
        var noToken = new com.github.gluhov.iotplatform.orchestrator.config.OutboundPolicy.NotSentException(
                "no token", new RuntimeException("keycloak"));
        when(http.change(any(), anyString(), anyString(), any(), any(), eq(true))).thenReturn(Mono.error(breakerOpen));
        when(http.event(any(), anyString(), anyString(), anyString(), anyLong(), any(), eq(true)))
                .thenReturn(Mono.error(bulkheadFull));
        when(router.create(any(), anyString(), anyString(), any(), eq(true))).thenReturn(Mono.error(noToken));
        when(router.cancel(anyString(), any(), eq(true))).thenReturn(Mono.error(breakerOpen));
        var owners = new SagaOwners(http, router);
        for (Step step : Step.values()) {
            assertThat(owners.invoke(state(step), true).outcome()).as("lookup %s", step).isEqualTo(Outcome.UNKNOWN);
        }
    }

    private static AxonOperationStore.State state(Step step) {
        var accepted = new AxonOperationStore.Accepted(ID, "issuer", "subject", "key", "hash", "d-1", "2.0", TRACE,
                Instant.parse("2027-01-01T00:00:00Z"));
        return new AxonOperationStore.State(accepted, step, true, "r-1", "1.0", "cmd-1", 123L, "PENDING", null);
    }
}
