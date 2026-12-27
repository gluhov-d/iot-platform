package com.github.gluhov.iotplatform.orchestrator.adapter.out.http;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.auth.ServiceTokenClient;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga;
import com.github.gluhov.iotplatform.orchestrator.config.OutboundPolicy;
import com.github.gluhov.iotplatform.orchestrator.config.ResilienceConfiguration;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.ExchangeFunction;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

class HttpSagaClientTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(2);
    private static final UUID OPERATION = UUID.fromString("536cc086-950f-4a87-a8df-12bed7f93c21");

    @Test
    void givenSetAccepted_whenChangeSent_thenOutcomeIsUnknownAndCarriesTraceparent() {
        var calls = new AtomicInteger();
        var client = client(request -> {
            calls.incrementAndGet();
            assertThat(request.method().name()).isEqualTo("POST");
            assertThat(request.headers().getFirst("traceparent")).isEqualTo("00-11111111111111111111111111111111-2222222222222222-01");
            return response(HttpStatus.ACCEPTED, "{\"deviceId\":\"d-1\",\"operationId\":\"536cc086-950f-4a87-a8df-12bed7f93c21\",\"stepId\":\"step-1\",\"action\":\"SET\",\"acceptedAt\":\"2026-01-01T00:00:00Z\"}");
        });

        StepVerifier.create(client.change(OPERATION, "d-1", "step-1", "2.0", "00-11111111111111111111111111111111-2222222222222222-01", false))
                .assertNext(result -> assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.UNKNOWN))
                .verifyComplete();
        assertThat(calls).hasValue(1);
    }

    @Test
    void givenChangeLookupApplied_whenRead_thenReturnsConfirmedOwnerData() {
        var client = client(request -> {
            assertThat(request.method().name()).isEqualTo("GET");
            assertThat(request.url().getPath()).endsWith("/devices/d-1/agent-version-changes/step-1");
            return response(HttpStatus.OK, "{\"deviceId\":\"d-1\",\"stepId\":\"step-1\",\"operationId\":\"536cc086-950f-4a87-a8df-12bed7f93c21\",\"result\":\"APPLIED\",\"oldVersion\":\"1.0\",\"routerId\":\"r-1\"}");
        });

        StepVerifier.create(client.change(OPERATION, "d-1", "step-1", "2.0", "00-11111111111111111111111111111111-2222222222222222-01", true))
                .assertNext(result -> {
                    assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.CONFIRMED);
                    assertThat(result.oldVersion()).isEqualTo("1.0");
                    assertThat(result.routerId()).isEqualTo("r-1");
                }).verifyComplete();
    }

    @Test
    void givenEventAccepted_whenPost_thenOutcomeIsConfirmedWithoutLookup() {
        var calls = new AtomicInteger();
        var client = client(request -> {
            calls.incrementAndGet();
            assertThat(request.method().name()).isEqualTo("POST");
            assertThat(request.headers().getFirst("traceparent")).isNotNull();
            return response(HttpStatus.ACCEPTED, "{\"eventId\":\"536cc086-950f-4a87-a8df-12bed7f93c21\",\"acceptedAt\":\"2026-01-01T00:00:00Z\"}");
        });

        StepVerifier.create(client.event(OPERATION, "d-1", "2.0", "cmd-1", 1767225600000L,
                        "00-11111111111111111111111111111111-2222222222222222-01", false))
                .assertNext(result -> assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.CONFIRMED))
                .verifyComplete();
        assertThat(calls).hasValue(1);
    }

    @Test
    void givenMatchingEvent_whenLookup_thenReturnsConfirmed() {
        var client = client(request -> response(HttpStatus.OK,
                "{\"eventId\":\"536cc086-950f-4a87-a8df-12bed7f93c21\",\"deviceId\":\"d-1\",\"timestampMs\":1767225600000,\"eventType\":\"AGENT_UPDATE_ACCEPTED\",\"sourceSystem\":\"api-orchestrator\",\"payload\":{\"operationId\":\"536cc086-950f-4a87-a8df-12bed7f93c21\",\"commandId\":\"cmd-1\",\"version\":\"2.0\"}}"));
        StepVerifier.create(client.event(OPERATION, "d-1", "2.0", "cmd-1", 1767225600000L,
                        "00-11111111111111111111111111111111-2222222222222222-01", true))
                .assertNext(result -> assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.CONFIRMED))
                .verifyComplete();
    }

    @Test
    void givenConflictResponse_whenChange_thenReturnsConflict() {
        var client = client(request -> response(HttpStatus.CONFLICT, "{}"));
        StepVerifier.create(client.change(OPERATION, "d-1", "step-1", "2.0",
                        "00-11111111111111111111111111111111-2222222222222222-01", false))
                .assertNext(result -> assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.CONFLICT))
                .verifyComplete();
    }

    @Test
    void givenEventLookupWithMismatchingIdentity_whenRead_thenReturnsConflict() {
        var client = client(request -> response(HttpStatus.OK,
                "{\"eventId\":\"536cc086-950f-4a87-a8df-12bed7f93c21\",\"deviceId\":\"other\",\"timestampMs\":1767225600000,\"eventType\":\"AGENT_UPDATE_ACCEPTED\",\"sourceSystem\":\"api-orchestrator\",\"payload\":{\"commandId\":\"cmd-1\",\"version\":\"2.0\"}}"));

        StepVerifier.create(client.event(OPERATION, "d-1", "2.0", "cmd-1", 1767225600000L,
                        "00-11111111111111111111111111111111-2222222222222222-01", true))
                .assertNext(result -> assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.CONFLICT))
                .verifyComplete();
    }

    @Test
    void givenDeviceNotVisible_whenLookup_thenReturnsUnknown() {
        var client = client(request -> response(HttpStatus.NOT_FOUND, "{}"));
        StepVerifier.create(client.change(OPERATION, "d-1", "step-1", null,
                        "00-11111111111111111111111111111111-2222222222222222-01", true))
                .assertNext(result -> assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.UNKNOWN))
                .verifyComplete();
    }

    @Test
    void givenUnauthorizedLookup_whenRead_thenReturnsUnknown() {
        var client = client(request -> response(HttpStatus.UNAUTHORIZED, "{}"));
        StepVerifier.create(client.change(OPERATION, "d-1", "step-1", null,
                        "00-11111111111111111111111111111111-2222222222222222-01", true))
                .assertNext(result -> assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.UNKNOWN))
                .verifyComplete();
    }

    @Test
    void givenEventAcceptedWithMismatchingId_whenPost_thenReturnsUnknown() {
        var client = client(request -> response(HttpStatus.ACCEPTED,
                "{\"eventId\":\"other\",\"acceptedAt\":\"2026-01-01T00:00:00Z\"}"));
        StepVerifier.create(client.event(OPERATION, "d-1", "2.0", "cmd-1", 1767225600000L,
                        "00-11111111111111111111111111111111-2222222222222222-01", false))
                .assertNext(result -> assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.UNKNOWN))
                .verifyComplete();
    }

    @Test
    void givenDeviceService503Series_whenChangeWrite_thenSinglePostPerCallAndBreakerOpens() {
        var posts = new AtomicInteger();
        var tokens = mock(ServiceTokenClient.class);
        when(tokens.token("device-service")).thenReturn(Mono.just("device-token"));
        var policy = new OutboundPolicy(new ResilienceConfiguration(TIMEOUT, Duration.ofMillis(1), TIMEOUT, TIMEOUT,
                4, 2, 50, TIMEOUT, 3, Duration.ofMillis(10), 0.5));
        var webClient = WebClient.builder().exchangeFunction(request -> {
            posts.incrementAndGet();
            return response(HttpStatus.SERVICE_UNAVAILABLE, "{}");
        }).build().mutate();
        var client = new HttpSagaClient(webClient, tokens, policy, "http://device-service", "http://event-service");
        for (int i = 0; i < 2; i++) {
            StepVerifier.create(client.change(OPERATION, "d-1", "step-1", "2.0",
                            "00-11111111111111111111111111111111-2222222222222222-01", false))
                    .assertNext(result -> assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.UNKNOWN))
                    .verifyComplete();
        }
        StepVerifier.create(client.change(OPERATION, "d-1", "step-1", "2.0",
                        "00-11111111111111111111111111111111-2222222222222222-01", false))
                .expectError(io.github.resilience4j.circuitbreaker.CallNotPermittedException.class).verify();
        assertThat(posts).hasValue(2);
    }

    @Test
    void givenCommandNotAccepted_whenChangeWrite_thenRejected() {
        var client = client(request -> response(HttpStatus.SERVICE_UNAVAILABLE, "{\"code\":\"COMMAND_NOT_ACCEPTED\"}"));
        StepVerifier.create(client.change(OPERATION, "d-1", "step-1", "2.0",
                        "00-11111111111111111111111111111111-2222222222222222-01", false))
                .assertNext(result -> assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.REJECTED))
                .verifyComplete();
    }

    @Test
    void givenEventService503Series_whenEventWrite_thenSinglePostPerCallAndBreakerOpens() {
        var posts = new AtomicInteger();
        var tokens = mock(ServiceTokenClient.class);
        when(tokens.token("event-service")).thenReturn(Mono.just("event-token"));
        var policy = new OutboundPolicy(new ResilienceConfiguration(TIMEOUT, Duration.ofMillis(1), TIMEOUT, TIMEOUT,
                4, 2, 50, TIMEOUT, 3, Duration.ofMillis(10), 0.5));
        var webClient = WebClient.builder().exchangeFunction(request -> {
            posts.incrementAndGet();
            return response(HttpStatus.SERVICE_UNAVAILABLE, "{}");
        }).build().mutate();
        var client = new HttpSagaClient(webClient, tokens, policy, "http://device-service", "http://event-service");
        for (int i = 0; i < 2; i++) {
            StepVerifier.create(client.event(OPERATION, "d-1", "2.0", "cmd-1", 1767225600000L,
                            "00-11111111111111111111111111111111-2222222222222222-01", false))
                    .assertNext(result -> assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.UNKNOWN))
                    .verifyComplete();
        }
        StepVerifier.create(client.event(OPERATION, "d-1", "2.0", "cmd-1", 1767225600000L,
                        "00-11111111111111111111111111111111-2222222222222222-01", false))
                .expectError(io.github.resilience4j.circuitbreaker.CallNotPermittedException.class).verify();
        assertThat(posts).hasValue(2);
    }

    @Test
    void givenKeycloakUnavailable_whenChange_thenSingleTokenPostAndNoDownstreamCall() {
        var tokenCalls = new AtomicInteger();
        var downstream = new AtomicInteger();
        ExchangeFunction auth = request -> {
            tokenCalls.incrementAndGet();
            return response(HttpStatus.SERVICE_UNAVAILABLE, "{}");
        };
        var policy = new OutboundPolicy(new ResilienceConfiguration(TIMEOUT, Duration.ofMillis(1), TIMEOUT, TIMEOUT,
                4, 10, 50, TIMEOUT, 2, Duration.ofMillis(10), 0.5));
        var tokens = new ServiceTokenClient(WebClient.builder().exchangeFunction(auth).build(), "http://auth/token",
                "orchestrator", "secret", Duration.ofSeconds(5), TIMEOUT,
                mock(org.springframework.security.oauth2.jwt.ReactiveJwtDecoder.class), policy);
        var webClient = WebClient.builder().exchangeFunction(request -> {
            downstream.incrementAndGet();
            return response(HttpStatus.ACCEPTED, "{}");
        }).build().mutate();
        var client = new HttpSagaClient(webClient, tokens, policy, "http://device-service", "http://event-service");
        StepVerifier.create(client.change(OPERATION, "d-1", "step-1", "2.0",
                        "00-11111111111111111111111111111111-2222222222222222-01", false))
                .expectError(OutboundPolicy.NotSentException.class).verify();
        assertThat(tokenCalls).hasValue(1);
        assertThat(downstream).hasValue(0);
    }

    @Test
    void givenChangeLookupBreakerOpen_whenLookup_thenUnknownWithoutDownstreamCall() {
        var calls = new AtomicInteger();
        var tokens = mock(ServiceTokenClient.class);
        when(tokens.token("device-service")).thenReturn(Mono.just("device-token"));
        var policy = new OutboundPolicy(new ResilienceConfiguration(TIMEOUT, Duration.ofMillis(1), TIMEOUT, TIMEOUT,
                2, 2, 50, TIMEOUT, 1, Duration.ofMillis(10), 0.5));
        var webClient = WebClient.builder().exchangeFunction(request -> {
            calls.incrementAndGet();
            return response(HttpStatus.SERVICE_UNAVAILABLE, "{}");
        }).build().mutate();
        var client = new HttpSagaClient(webClient, tokens, policy, "http://device-service", "http://event-service");
        for (int i = 0; i < 2; i++) {
            StepVerifier.create(client.change(OPERATION, "d-1", "step-1", "2.0",
                            "00-11111111111111111111111111111111-2222222222222222-01", false))
                    .assertNext(result -> assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.UNKNOWN))
                    .verifyComplete();
        }

        StepVerifier.create(client.change(OPERATION, "d-1", "step-1", "2.0",
                        "00-11111111111111111111111111111111-2222222222222222-01", true))
                .assertNext(result -> assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.UNKNOWN))
                .verifyComplete();
        assertThat(calls).hasValue(2);
    }

    @Test
    void givenEventLookupBreakerOpen_whenLookup_thenUnknownWithoutDownstreamCall() {
        var calls = new AtomicInteger();
        var tokens = mock(ServiceTokenClient.class);
        when(tokens.token("event-service")).thenReturn(Mono.just("event-token"));
        var policy = new OutboundPolicy(new ResilienceConfiguration(TIMEOUT, Duration.ofMillis(1), TIMEOUT, TIMEOUT,
                2, 2, 50, TIMEOUT, 1, Duration.ofMillis(10), 0.5));
        var webClient = WebClient.builder().exchangeFunction(request -> {
            calls.incrementAndGet();
            return response(HttpStatus.SERVICE_UNAVAILABLE, "{}");
        }).build().mutate();
        var client = new HttpSagaClient(webClient, tokens, policy, "http://device-service", "http://event-service");
        for (int i = 0; i < 2; i++) {
            StepVerifier.create(client.event(OPERATION, "d-1", "2.0", "cmd-1", 1767225600000L,
                            "00-11111111111111111111111111111111-2222222222222222-01", false))
                    .assertNext(result -> assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.UNKNOWN))
                    .verifyComplete();
        }

        StepVerifier.create(client.event(OPERATION, "d-1", "2.0", "cmd-1", 1767225600000L,
                        "00-11111111111111111111111111111111-2222222222222222-01", true))
                .assertNext(result -> assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.UNKNOWN))
                .verifyComplete();
        assertThat(calls).hasValue(2);
    }

    @Test
    void givenKeycloakUnavailable_whenLookupChange_thenUnknownAndNoDownstreamCall() {
        var tokenCalls = new AtomicInteger();
        var downstream = new AtomicInteger();
        ExchangeFunction auth = request -> {
            tokenCalls.incrementAndGet();
            return response(HttpStatus.SERVICE_UNAVAILABLE, "{}");
        };
        var policy = new OutboundPolicy(new ResilienceConfiguration(TIMEOUT, Duration.ofMillis(1), TIMEOUT, TIMEOUT,
                4, 10, 50, TIMEOUT, 2, Duration.ofMillis(10), 0.5));
        var tokens = new ServiceTokenClient(WebClient.builder().exchangeFunction(auth).build(), "http://auth/token",
                "orchestrator", "secret", Duration.ofSeconds(5), TIMEOUT,
                mock(org.springframework.security.oauth2.jwt.ReactiveJwtDecoder.class), policy);
        var webClient = WebClient.builder().exchangeFunction(request -> {
            downstream.incrementAndGet();
            return response(HttpStatus.ACCEPTED, "{}");
        }).build().mutate();
        var client = new HttpSagaClient(webClient, tokens, policy, "http://device-service", "http://event-service");
        StepVerifier.create(client.change(OPERATION, "d-1", "step-1", "2.0",
                        "00-11111111111111111111111111111111-2222222222222222-01", true))
                .assertNext(result -> assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.UNKNOWN))
                .verifyComplete();
        assertThat(tokenCalls).hasValue(1);
        assertThat(downstream).hasValue(0);
    }

    @Test
    void givenKeycloakUnavailable_whenLookupEvent_thenUnknownAndNoDownstreamCall() {
        var tokenCalls = new AtomicInteger();
        var downstream = new AtomicInteger();
        ExchangeFunction auth = request -> {
            tokenCalls.incrementAndGet();
            return response(HttpStatus.SERVICE_UNAVAILABLE, "{}");
        };
        var policy = new OutboundPolicy(new ResilienceConfiguration(TIMEOUT, Duration.ofMillis(1), TIMEOUT, TIMEOUT,
                4, 10, 50, TIMEOUT, 2, Duration.ofMillis(10), 0.5));
        var tokens = new ServiceTokenClient(WebClient.builder().exchangeFunction(auth).build(), "http://auth/token",
                "orchestrator", "secret", Duration.ofSeconds(5), TIMEOUT,
                mock(org.springframework.security.oauth2.jwt.ReactiveJwtDecoder.class), policy);
        var webClient = WebClient.builder().exchangeFunction(request -> {
            downstream.incrementAndGet();
            return response(HttpStatus.ACCEPTED, "{}");
        }).build().mutate();
        var client = new HttpSagaClient(webClient, tokens, policy, "http://device-service", "http://event-service");
        StepVerifier.create(client.event(OPERATION, "d-1", "2.0", "cmd-1", 1767225600000L,
                        "00-11111111111111111111111111111111-2222222222222222-01", true))
                .assertNext(result -> assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.UNKNOWN))
                .verifyComplete();
        assertThat(tokenCalls).hasValue(1);
        assertThat(downstream).hasValue(0);
    }

    private static HttpSagaClient client(ExchangeFunction exchange) {
        var tokens = mock(ServiceTokenClient.class);
        when(tokens.token("device-service")).thenReturn(Mono.just("device-token"));
        when(tokens.token("event-service")).thenReturn(Mono.just("event-token"));
        var settings = new ResilienceConfiguration(TIMEOUT, Duration.ofMillis(1), TIMEOUT, TIMEOUT,
                4, 10, 50, TIMEOUT, 2, Duration.ofMillis(10), 0.5);
        // Как при автоматической инструментации: исходящий клиент назначает собственный traceparent.
        var webClient = WebClient.builder().filter((request, next) -> next.exchange(
                org.springframework.web.reactive.function.client.ClientRequest.from(request)
                        .headers(headers -> headers.set("traceparent", "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01"))
                        .build())).exchangeFunction(exchange).build();
        return new HttpSagaClient(webClient.mutate(), tokens, new OutboundPolicy(settings),
                "http://device-service", "http://event-service");
    }

    private static Mono<ClientResponse> response(HttpStatus status, String body) {
        return Mono.just(ClientResponse.create(status).header("Content-Type", "application/json").body(body).build());
    }
}
