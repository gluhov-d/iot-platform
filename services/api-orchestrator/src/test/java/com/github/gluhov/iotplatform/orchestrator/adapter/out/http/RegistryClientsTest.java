package com.github.gluhov.iotplatform.orchestrator.adapter.out.http;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.auth.ServiceTokenClient;
import com.github.gluhov.iotplatform.orchestrator.config.OutboundPolicy;
import com.github.gluhov.iotplatform.orchestrator.config.ResilienceConfiguration;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.ExchangeFunction;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

class RegistryClientsTest {
    @Test
    void givenKeycloakUnavailable_whenDeviceRead_thenSingleTokenPostAndNoDownstreamCall() {
        var tokenCalls = new AtomicInteger();
        var downstream = new AtomicInteger();
        ExchangeFunction auth = request -> {
            tokenCalls.incrementAndGet();
            return Mono.just(ClientResponse.create(HttpStatus.SERVICE_UNAVAILABLE).header("Content-Type", "application/json")
                    .body("{}").build());
        };
        var policy = new OutboundPolicy(new ResilienceConfiguration(Duration.ofSeconds(2), Duration.ofMillis(10),
                Duration.ofSeconds(2), Duration.ofSeconds(1), 4, 10, 50, Duration.ofSeconds(5), 2, Duration.ofMillis(10), 0.5));
        var tokens = new ServiceTokenClient(WebClient.builder().exchangeFunction(auth).build(), "http://auth/token",
                "orchestrator", "secret", Duration.ofSeconds(5), Duration.ofSeconds(2),
                mock(org.springframework.security.oauth2.jwt.ReactiveJwtDecoder.class), policy);
        ExchangeFunction downstreamExchange = request -> {
            downstream.incrementAndGet();
            return Mono.just(ClientResponse.create(HttpStatus.OK).header("Content-Type", "application/json")
                    .body("{}").build());
        };
        var clients = new RegistryClients(WebClient.builder().exchangeFunction(downstreamExchange), tokens, policy,
                "http://device-service", "http://event-service");
        StepVerifier.create(clients.device("d-1")).expectError(OutboundPolicy.NotSentException.class).verify();
        StepVerifier.create(clients.events("d-1", null, null, null, null)).expectError(OutboundPolicy.NotSentException.class).verify();
        assertThat(tokenCalls).hasValue(2);
        assertThat(downstream).hasValue(0);
    }
}
