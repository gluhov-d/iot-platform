package com.github.gluhov.iotplatform.orchestrator.adapter.in.http;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.AxonOperationStore;
import com.github.gluhov.iotplatform.orchestrator.api.model.AgentUpdateRequest;
import com.github.gluhov.iotplatform.orchestrator.domain.model.BrowserSession;
import java.time.Duration;
import java.time.Instant;
import java.util.NoSuchElementException;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

class AgentUpdatesControllerTest {
    private static final UUID ID = UUID.fromString("536cc086-950f-4a87-a8df-12bed7f93c21");
    private static final BrowserSession OWNER = new BrowserSession("user-1", UUID.randomUUID().toString(), null, null, 1,
            UUID.randomUUID().toString(), Instant.now().plusSeconds(600), Instant.now().plusSeconds(600));

    @Test
    void givenValidSession_whenStart_thenReturnsAcceptedAndLocationAfterAxonAccept() {
        var store = mock(AxonOperationStore.class);
        var controller = new AgentUpdatesController(store, Duration.ofHours(1), "issuer");
        var exchange = exchange(OWNER);
        when(store.accept(org.mockito.ArgumentMatchers.eq("issuer"), org.mockito.ArgumentMatchers.eq("user-1"),
                org.mockito.ArgumentMatchers.eq("key-1"), org.mockito.ArgumentMatchers.eq("device-1"),
                org.mockito.ArgumentMatchers.eq("2.0"), org.mockito.ArgumentMatchers.isNull(),
                org.mockito.ArgumentMatchers.any())).thenReturn(ID);

        StepVerifier.create(controller.startAgentUpdate("device-1", java.net.URI.create("https://localhost"), OWNER.csrf(), "key-1",
                        Mono.just(new AgentUpdateRequest().targetVersion("2.0")), null, exchange))
                .assertNext(response -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
                    assertThat(response.getHeaders().getLocation()).hasPath("/api/v1/agent-updates/" + ID);
                    assertThat(response.getBody().getOperationId()).isEqualTo(ID);
                }).verifyComplete();
    }

    @Test
    void givenIdempotencyConflict_whenStart_thenPreservesContractReason() {
        var store = mock(AxonOperationStore.class);
        var controller = new AgentUpdatesController(store, Duration.ofHours(1), "issuer");
        when(store.accept(org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.isNull(),
                org.mockito.ArgumentMatchers.any())).thenThrow(new AxonOperationStore.Conflict());

        StepVerifier.create(controller.startAgentUpdate("device-1", java.net.URI.create("https://localhost"), OWNER.csrf(), "key-1",
                        Mono.just(new AgentUpdateRequest().targetVersion("2.0")), null, exchange(OWNER)))
                .expectErrorSatisfies(error -> {
                    var status = (ResponseStatusException) error;
                    assertThat(status.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
                    assertThat(status.getReason()).isEqualTo("IDEMPOTENCY_CONFLICT");
                }).verify();
    }

    @Test
    void givenForeignOperation_whenReadStatus_thenReturnsNotFound() {
        var store = mock(AxonOperationStore.class);
        when(store.state(ID)).thenReturn(new AxonOperationStore.State(
                new AxonOperationStore.Accepted(ID, "issuer", "another-user", "k", "h", "device-1", "2.0",
                        null, Instant.now().plusSeconds(30)), com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.Step.SET,
                false, null, null, null, 0, "ACCEPTED", null));
        var controller = new AgentUpdatesController(store, Duration.ofSeconds(30), "issuer");
        StepVerifier.create(controller.getAgentUpdate(ID, exchange(OWNER)))
                .expectErrorSatisfies(error -> assertThat(((ResponseStatusException) error).getStatusCode())
                        .isEqualTo(HttpStatus.NOT_FOUND)).verify();
    }

    @Test
    void givenMissingOperation_whenReadStatus_thenReturnsNotFound() {
        var store = mock(AxonOperationStore.class);
        when(store.state(ID)).thenThrow(new NoSuchElementException());
        var controller = new AgentUpdatesController(store, Duration.ofSeconds(30), "issuer");
        StepVerifier.create(controller.getAgentUpdate(ID, exchange(OWNER)))
                .expectErrorSatisfies(error -> assertThat(((ResponseStatusException) error).getStatusCode())
                        .isEqualTo(HttpStatus.NOT_FOUND)).verify();
    }

    @Test
    void givenInvalidTargetVersionOrDeviceId_whenStart_thenBadRequestBeforeAxonAccept() {
        var store = mock(AxonOperationStore.class);
        var controller = new AgentUpdatesController(store, Duration.ofHours(1), "issuer");
        for (String version : new String[]{"v1_rc", "123456789012345678901234567890123", "", null}) {
            StepVerifier.create(controller.startAgentUpdate("device-1", java.net.URI.create("https://localhost"), OWNER.csrf(),
                            "key-1", Mono.just(new AgentUpdateRequest().targetVersion(version)), null, exchange(OWNER)))
                    .expectErrorSatisfies(error -> {
                        var status = (ResponseStatusException) error;
                        assertThat(status.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
                        assertThat(status.getReason()).isEqualTo("VALIDATION_FAILED");
                    }).verify();
        }
        for (String device : new String[]{"a b", "a/b", " "}) {
            StepVerifier.create(controller.startAgentUpdate(device, java.net.URI.create("https://localhost"), OWNER.csrf(),
                            "key-1", Mono.just(new AgentUpdateRequest().targetVersion("2.0")), null, exchange(OWNER)))
                    .expectErrorSatisfies(error -> {
                        var status = (ResponseStatusException) error;
                        assertThat(status.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
                        assertThat(status.getReason()).isEqualTo("VALIDATION_FAILED");
                    }).verify();
        }
        org.mockito.Mockito.verifyNoInteractions(store);
    }

    private static MockServerWebExchange exchange(BrowserSession session) {
        var exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/api/v1/agent-updates").build());
        exchange.getAttributes().put(SessionController.SESSION, session);
        return exchange;
    }
}
