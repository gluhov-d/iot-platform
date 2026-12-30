package com.github.gluhov.iotplatform.orchestrator.adapter.out.auth;

import static org.assertj.core.api.Assertions.assertThat;

import com.github.gluhov.iotplatform.orchestrator.config.OutboundPolicy;
import com.github.gluhov.iotplatform.orchestrator.config.ResilienceConfiguration;
import com.github.gluhov.iotplatform.orchestrator.config.SessionProperties;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.test.StepVerifier;

class BrowserIdentityClientTest {
    @Test
    void givenJwksUnavailable_whenVerifyColdCache_thenRequestGoesThroughKeycloakBreaker() throws Exception {
        var calls = new AtomicInteger();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/realms/iot-platform/protocol/openid-connect/certs", exchange -> {
            try (exchange) {
                calls.incrementAndGet();
                exchange.sendResponseHeaders(503, -1);
            }
        });
        server.start();
        try {
            var policy = new OutboundPolicy(new ResilienceConfiguration(Duration.ofSeconds(2), Duration.ofMillis(10),
                    Duration.ofSeconds(2), Duration.ofSeconds(1), 4, 1, 100, Duration.ofSeconds(5), 1, Duration.ofMillis(10), 0.5));
            var properties = new SessionProperties("http://127.0.0.1:" + server.getAddress().getPort() + "/realms/iot-platform",
                    "api-orchestrator-bff", "secret", "https://app.example.invalid",
                    "a2V5LWF0LWxlYXN0LTMyLWJ5dGVzLWxvbmcxMjM0NTY=", Duration.ofSeconds(2),
                    Duration.ofMinutes(1), Duration.ofSeconds(5), Duration.ofSeconds(5));
            var client = new BrowserIdentityClient(WebClient.builder(), properties, policy);
            StepVerifier.create(client.verify("eyJhbGciOiJSUzI1NiIsImtpZCI6ImsxIn0.eyJzdWIiOiJ1In0.c2ln")).expectError().verify(Duration.ofSeconds(5));
            assertThat(calls).hasValue(1);
            StepVerifier.create(client.verify("eyJhbGciOiJSUzI1NiIsImtpZCI6ImsxIn0.eyJzdWIiOiJ1In0.c2ln"))
                    .expectError(io.github.resilience4j.circuitbreaker.CallNotPermittedException.class)
                    .verify(Duration.ofSeconds(2));
            assertThat(calls).hasValue(1);
        } finally {
            server.stop(0);
        }
    }
}
