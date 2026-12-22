package com.github.gluhov.iotplatform.orchestrator.adapter.in.http;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.auth.BrowserIdentityClient;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.session.RedisRateLimiter;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.session.RedisSessionAdapter;
import com.github.gluhov.iotplatform.orchestrator.config.OutboundPolicy;
import com.github.gluhov.iotplatform.orchestrator.config.SessionProperties;
import com.github.gluhov.iotplatform.orchestrator.domain.model.BrowserSession;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpCookie;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AgentUpdatesProblemTest {
    @Test
    void givenMissingOperation_whenRead_thenProblemUsesContractCode() {
        var fixture = new Fixture();
        var exchange = fixture.exchange(false);
        fixture.filter(exchange, new ResponseStatusException(HttpStatus.NOT_FOUND));
        assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(fixture.code(exchange)).isEqualTo("OPERATION_NOT_FOUND");
    }

    @Test
    void givenIdempotencyConflict_whenStart_thenProblemUsesContractCode() {
        var fixture = new Fixture();
        var exchange = fixture.exchange(true);
        fixture.filter(exchange, new ResponseStatusException(HttpStatus.CONFLICT, "IDEMPOTENCY_CONFLICT"));
        assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(fixture.code(exchange)).isEqualTo("IDEMPOTENCY_CONFLICT");
    }

    @Test
    void givenDeviceBusy_whenStart_thenProblemUsesContractCode() {
        var fixture = new Fixture();
        var exchange = fixture.exchange(true);
        fixture.filter(exchange, new ResponseStatusException(HttpStatus.CONFLICT, "DEVICE_UPDATE_IN_PROGRESS"));
        assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(fixture.code(exchange)).isEqualTo("DEVICE_UPDATE_IN_PROGRESS");
    }

    private static final class Fixture {
        private final ObjectMapper mapper = tools.jackson.databind.json.JsonMapper.builder()
                .addMixIn(org.springframework.http.ProblemDetail.class,
                        org.springframework.http.converter.json.ProblemDetailJacksonMixin.class).build();
        private final BrowserIdentityClient identity = mock(BrowserIdentityClient.class);
        private final RedisSessionAdapter redis = mock(RedisSessionAdapter.class);
        private final RedisRateLimiter limits = mock(RedisRateLimiter.class);
        private final OutboundPolicy policy = mock(OutboundPolicy.class);
        private final SessionProperties properties = new SessionProperties("issuer", "client", "unused", "https://localhost",
                "unused", Duration.ofSeconds(5), Duration.ofMinutes(10), Duration.ZERO, Duration.ofSeconds(1));
        private final SessionSecurity security = new SessionSecurity(properties, identity, mapper, redis, limits, policy);

        Fixture() {
            var session = new BrowserSession("user", "session-id", "access", "refresh", 1, "csrf",
                    Instant.now().plusSeconds(600), Instant.now().plusSeconds(600));
            var jwt = Jwt.withTokenValue("token").header("alg", "none").subject("user")
                    .claim("sid", "session-id").claim("realm_access", Map.of("roles", List.of("agents.update"))).build();
            when(redis.read(anyString())).thenReturn(Mono.just(mapper.writeValueAsString(session)));
            when(identity.verify(anyString())).thenReturn(Mono.just(jwt));
            when(limits.start(anyString())).thenReturn(Mono.just(0L));
            when(policy.request(any())).thenAnswer(invocation -> invocation.getArgument(0));
        }

        MockServerWebExchange exchange(boolean post) {
            var request = post ? MockServerHttpRequest.post("/api/v1/devices/device/agent-updates")
                    : MockServerHttpRequest.get("/api/v1/agent-updates/123");
            return MockServerWebExchange.from(request.header("Origin", "https://localhost")
                    .header("X-CSRF-Token", "csrf")
                    .header("User-Agent", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/130.0 Safari/537.36")
                    .cookie(new HttpCookie("__Host-session", "a".repeat(43))).build());
        }

        void filter(MockServerWebExchange exchange, ResponseStatusException error) {
            WebFilterChain chain = ignored -> Mono.error(error);
            Mono<Void> result = ReflectionTestUtils.invokeMethod(security, "filter", exchange, chain);
            result.block(Duration.ofSeconds(5));
        }

        String code(MockServerWebExchange exchange) {
            return mapper.readTree(exchange.getResponse().getBodyAsString().block()).path("code").asText();
        }
    }
}
