package com.github.gluhov.iotplatform.orchestrator.adapter.out.auth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import com.github.gluhov.iotplatform.orchestrator.config.OutboundPolicy;
import com.github.gluhov.iotplatform.orchestrator.config.ResilienceConfiguration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.ExchangeFunction;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

class ServiceTokenClientTest {
    private static final Duration SKEW = Duration.ofSeconds(10);
    private static final Duration TIMEOUT = Duration.ofSeconds(2);

    @Test
    void givenValidToken_whenRequestedAgain_thenUsesCache() {
        var decoder = mock(ReactiveJwtDecoder.class);
        var jwt = jwt(List.of("device-service"), "orchestrator", Instant.now().plusSeconds(300));
        when(decoder.decode("opaque.jwt.token")).thenReturn(Mono.just(jwt));
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var client = client(decoder, calls, "opaque.jwt.token");

        StepVerifier.create(client.token("device-service").flatMap(first -> client.token("device-service")
                .map(second -> first + ":" + second)))
                .expectNext("opaque.jwt.token:opaque.jwt.token").verifyComplete();
        assertThat(calls).hasValue(1);
    }

    @Test
    void givenWrongAudience_whenRequested_thenRejectsToken() {
        var decoder = mock(ReactiveJwtDecoder.class);
        when(decoder.decode("opaque.jwt.token")).thenReturn(Mono.just(jwt(List.of("event-service"), "orchestrator", Instant.now().plusSeconds(300))));
        StepVerifier.create(client(decoder, new java.util.concurrent.atomic.AtomicInteger(), "opaque.jwt.token").token("device-service"))
                .expectError(IllegalArgumentException.class).verify();
    }

    @Test
    void givenWrongAuthorizedParty_whenRequested_thenRejectsToken() {
        var decoder = mock(ReactiveJwtDecoder.class);
        when(decoder.decode("opaque.jwt.token")).thenReturn(Mono.just(jwt(List.of("device-service"), "other-client", Instant.now().plusSeconds(300))));
        StepVerifier.create(client(decoder, new java.util.concurrent.atomic.AtomicInteger(), "opaque.jwt.token").token("device-service"))
                .expectError(IllegalArgumentException.class).verify();
    }

    @Test
    void givenExpiryInsideSkew_whenRequested_thenRejectsToken() {
        var decoder = mock(ReactiveJwtDecoder.class);
        when(decoder.decode("opaque.jwt.token")).thenReturn(Mono.just(jwt(List.of("device-service"), "orchestrator", Instant.now().plusSeconds(5))));
        StepVerifier.create(client(decoder, new java.util.concurrent.atomic.AtomicInteger(), "opaque.jwt.token").token("device-service"))
                .expectError(IllegalArgumentException.class).verify();
    }

    @Test
    void givenUnsupportedAudience_whenRequested_thenNoRequest() {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var client = client(mock(ReactiveJwtDecoder.class), calls, "opaque.jwt.token");
        StepVerifier.create(client.token("unknown")).expectError(IllegalArgumentException.class).verify();
        assertThat(calls).hasValue(0);
    }

    @Test
    void givenConcurrentAndDeferredSubscribers_whenSameAudience_thenOnlyOneGrant() {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var pending = reactor.core.publisher.Sinks.<Jwt>one();
        var client = client(value -> pending.asMono(), calls, "opaque.jwt.token");
        var deferred = client.token("device-service");
        var first = client.token("device-service").toFuture();
        var second = client.token("device-service").toFuture();
        assertThat(calls).hasValue(1);
        pending.tryEmitValue(jwt(List.of("device-service"), "orchestrator", Instant.now().plusSeconds(300)));
        assertThat(first.join()).isEqualTo(second.join());
        assertThat(deferred.block(TIMEOUT)).isEqualTo(first.join());
        assertThat(calls).hasValue(1);
    }

    @Test
    void givenExpiredCache_whenRequestedAgain_thenRefreshesForSameAudience() throws Exception {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var decoder = mock(ReactiveJwtDecoder.class);
        when(decoder.decode("token-1")).thenAnswer(inv -> Mono.just(jwt("token-1", List.of("router-manager"), "orchestrator",
                Instant.now().plusSeconds(11))));
        when(decoder.decode("token-2")).thenAnswer(inv -> Mono.just(jwt("token-2", List.of("router-manager"), "orchestrator",
                Instant.now().plusSeconds(300))));
        ExchangeFunction exchange = request -> {
            int attempt = calls.incrementAndGet();
            return Mono.just(ClientResponse.create(org.springframework.http.HttpStatus.OK)
                    .header("Content-Type", "application/json")
                    .body("{\"access_token\":\"token-" + attempt + "\",\"token_type\":\"Bearer\",\"expires_in\":300}").build());
        };
        var client = new ServiceTokenClient(WebClient.builder().exchangeFunction(exchange).build(), "http://auth/token",
                "orchestrator", java.util.UUID.randomUUID().toString(), SKEW, TIMEOUT, decoder,
                new OutboundPolicy(new ResilienceConfiguration(TIMEOUT, Duration.ofMillis(1), TIMEOUT, TIMEOUT,
                        4, 10, 50, TIMEOUT, 2, Duration.ofMillis(10), 0.5)));

        assertThat(client.token("router-manager").block(TIMEOUT)).isEqualTo("token-1");
        Thread.sleep(1500);
        assertThat(client.token("router-manager").block(TIMEOUT)).isEqualTo("token-2");
        assertThat(calls).hasValue(2);
    }

    @Test
    void givenDecoderFailure_whenTokenRequestedTwice_thenKeycloakBreakerOpensWithoutSecondGrant() {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var decoder = mock(ReactiveJwtDecoder.class);
        when(decoder.decode(org.mockito.ArgumentMatchers.anyString())).thenReturn(Mono.error(new RuntimeException("jwks unavailable")));
        ExchangeFunction exchange = request -> {
            calls.incrementAndGet();
            return Mono.just(ClientResponse.create(org.springframework.http.HttpStatus.OK)
                    .header("Content-Type", "application/json")
                    .body("{\"access_token\":\"opaque.jwt.token\",\"token_type\":\"Bearer\",\"expires_in\":300}").build());
        };
        var policy = new OutboundPolicy(new ResilienceConfiguration(TIMEOUT, Duration.ofMillis(1), TIMEOUT, TIMEOUT,
                4, 1, 100, TIMEOUT, 1, Duration.ofMillis(10), 0.5));
        var client = new ServiceTokenClient(WebClient.builder().exchangeFunction(exchange).build(), "http://auth/token",
                "orchestrator", java.util.UUID.randomUUID().toString(), SKEW, TIMEOUT, decoder, policy);
        StepVerifier.create(client.token("device-service")).expectError(RuntimeException.class).verify();
        StepVerifier.create(client.token("device-service"))
                .expectError(io.github.resilience4j.circuitbreaker.CallNotPermittedException.class).verify();
        assertThat(calls).hasValue(1);
    }

    private static Jwt jwt(String token, List<String> audience, String azp, Instant expiry) {
        return Jwt.withTokenValue(token).header("alg", "RS256").claim("aud", audience)
                .claim("azp", azp).expiresAt(expiry).issuedAt(Instant.now()).build();
    }

    private static Jwt jwt(List<String> audience, String azp, Instant expiry) {
        return jwt("opaque.jwt.token", audience, azp, expiry);
    }

    private static ServiceTokenClient client(ReactiveJwtDecoder decoder, java.util.concurrent.atomic.AtomicInteger calls, String token) {
        ExchangeFunction exchange = request -> {
            calls.incrementAndGet();
            return Mono.just(ClientResponse.create(org.springframework.http.HttpStatus.OK)
                    .header("Content-Type", "application/json")
                    .body("{\"access_token\":\"" + token + "\",\"token_type\":\"Bearer\",\"expires_in\":300}").build());
        };
        return new ServiceTokenClient(WebClient.builder().exchangeFunction(exchange).build(), "http://auth/token",
                "orchestrator", java.util.UUID.randomUUID().toString(), SKEW, TIMEOUT, decoder,
                new OutboundPolicy(new ResilienceConfiguration(TIMEOUT, Duration.ofMillis(1), TIMEOUT, TIMEOUT,
                        4, 10, 50, TIMEOUT, 2, Duration.ofMillis(10), 0.5)));
    }
}
