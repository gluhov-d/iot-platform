package com.github.gluhov.iotplatform.orchestrator.adapter.in.http;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.auth.BrowserIdentityClient;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.session.RedisSessionAdapter;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.session.RedisRateLimiter;
import com.github.gluhov.iotplatform.orchestrator.api.SessionApi;
import com.github.gluhov.iotplatform.orchestrator.api.model.LoginRequest;
import com.github.gluhov.iotplatform.orchestrator.api.model.SessionResponse;
import com.github.gluhov.iotplatform.orchestrator.config.SessionProperties;
import com.github.gluhov.iotplatform.orchestrator.domain.model.BrowserSession;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;

@RestController
public class SessionController implements SessionApi {
    static final String COOKIE = "__Host-session";
    static final String SESSION = BrowserSession.class.getName();
    private static final SecureRandom RANDOM = new SecureRandom();
    private final RedisSessionAdapter redis;
    private final BrowserIdentityClient identity;
    private final ObjectMapper mapper;
    private final SessionProperties properties;
    private final RedisRateLimiter limits;

    public SessionController(RedisSessionAdapter redis, BrowserIdentityClient identity, ObjectMapper mapper,
                             SessionProperties properties, RedisRateLimiter limits) {
        this.limits = limits;
        this.redis = redis;
        this.identity = identity;
        this.mapper = mapper;
        this.properties = properties;
    }

    static String randomId() {
        byte[] bytes = new byte[32];
        RANDOM.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    static String key(ServerWebExchange exchange, String id) {
        String agent = exchange.getRequest().getHeaders().getFirst(HttpHeaders.USER_AGENT);
        String fingerprint = BrowserSession.fingerprint(agent)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.UNAUTHORIZED));
        return "orchestrator:session:v1:" + BrowserSession.hash(id) + ":" + fingerprint;
    }

    static String currentKey(ServerWebExchange exchange) {
        var cookies = exchange.getRequest().getCookies().get(COOKIE);
        if (cookies == null || cookies.size() != 1 || !cookies.getFirst().getValue().matches("[A-Za-z0-9_-]{43}")) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
        }
        return key(exchange, cookies.getFirst().getValue());
    }

    private ResponseCookie cookie(String value, Duration ttl) {
        return ResponseCookie.from(COOKIE, value).httpOnly(true).secure(true).path("/")
                .sameSite("Strict").maxAge(ttl).build();
    }

    private ResponseEntity<SessionResponse> response(BrowserSession session) {
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(new SessionResponse(session.csrf()));
    }

    @Override
    public Mono<ResponseEntity<SessionResponse>> login(URI origin, Mono<LoginRequest> request, ServerWebExchange exchange) {
        String id = randomId();
        String key = key(exchange, id);
        // Не доверяем переданным браузером X-Forwarded-For и Forwarded.
        var remote = exchange.getRequest().getRemoteAddress();
        if (remote == null || remote.getAddress() == null) return Mono.error(new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE));
        String ip = remote.getAddress().getHostAddress();
        return request.flatMap(body -> SessionSecurity.admit(exchange, limits.login(ip, body.getUsername()))
                        .then(Mono.defer(() -> identity.login(body.getUsername(), body.getPassword(), randomId()))))
                .flatMap(session -> {
                    Duration ttl = Duration.between(Instant.now(), session.deadline());
                    return redis.create(key, mapper.writeValueAsString(session), ttl).filter(Boolean::booleanValue)
                            .switchIfEmpty(Mono.error(new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE)))
                            .map(created -> {
                                exchange.getResponse().addCookie(cookie(id, ttl));
                                return response(session);
                            });
                }).timeout(properties.timeout());
    }

    @Override
    public Mono<ResponseEntity<SessionResponse>> getSession(ServerWebExchange exchange) {
        return Mono.just(response(exchange.getRequiredAttribute(SESSION)));
    }

    @Override
    public Mono<ResponseEntity<Void>> logout(URI origin, String csrf, ServerWebExchange exchange) {
        return redis.revoke(currentKey(exchange)).switchIfEmpty(Mono.error(new ResponseStatusException(HttpStatus.UNAUTHORIZED)))
                .flatMap(value -> {
                    exchange.getResponse().addCookie(cookie("", Duration.ZERO));
                    return identity.logout(mapper.readValue(value, BrowserSession.class))
                            .onErrorMap(error -> new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "REMOTE_LOGOUT_UNCONFIRMED"))
                            .thenReturn(ResponseEntity.noContent().<Void>build());
                });
    }
}
