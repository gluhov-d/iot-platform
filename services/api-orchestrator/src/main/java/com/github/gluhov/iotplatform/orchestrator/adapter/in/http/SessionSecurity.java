package com.github.gluhov.iotplatform.orchestrator.adapter.in.http;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.auth.BrowserIdentityClient;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.session.RedisSessionAdapter;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.session.RedisRateLimiter;
import org.springframework.beans.factory.annotation.Value;
import com.github.gluhov.iotplatform.orchestrator.config.SessionProperties;
import com.github.gluhov.iotplatform.orchestrator.config.OutboundPolicy;
import com.github.gluhov.iotplatform.orchestrator.domain.model.BrowserSession;
import io.micrometer.tracing.handler.TracingObservationHandler.TracingContext;
import org.springframework.http.server.reactive.observation.ServerRequestObservationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.*;
import org.springframework.http.server.PathContainer;
import org.springframework.security.config.web.server.SecurityWebFiltersOrder;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.security.web.server.context.NoOpServerSecurityContextRepository;
import org.springframework.web.server.*;
import org.springframework.web.util.pattern.PathPattern;
import org.springframework.web.util.pattern.PathPatternParser;
import reactor.core.publisher.Mono;
import tools.jackson.databind.ObjectMapper;

import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.springframework.http.HttpStatus.*;

@Configuration(proxyBeanMethods = false)
public class SessionSecurity {
    private static final PathPattern DEVICE = PathPatternParser.defaultInstance.parse("/api/v1/devices/{deviceId}");
    private static final PathPattern WITH_EVENTS = PathPatternParser.defaultInstance.parse("/api/v1/devices/{deviceId}/with-events");
    private static final PathPattern START = PathPatternParser.defaultInstance.parse("/api/v1/devices/{deviceId}/agent-updates");
    private static final PathPattern STATUS = PathPatternParser.defaultInstance.parse("/api/v1/agent-updates/{operationId}");
    private final SessionProperties settings;
    private final BrowserIdentityClient identity;
    private final ObjectMapper mapper;
    private final RedisSessionAdapter redis;
    private final RedisRateLimiter limits;
    private final OutboundPolicy policy;

    public SessionSecurity(SessionProperties settings, BrowserIdentityClient identity, ObjectMapper mapper,
                           RedisSessionAdapter redis, RedisRateLimiter limits, OutboundPolicy policy) {
        this.policy = policy;
        this.limits = limits;
        this.settings = settings;
        this.identity = identity;
        this.mapper = mapper;
        this.redis = redis;
    }

    @Bean
    static RedisSessionAdapter sessionStorage(ReactiveStringRedisTemplate template, SessionProperties settings) {
        return new RedisSessionAdapter(template, Base64.getDecoder().decode(settings.key()), settings.timeout());
    }

    @Bean
    static RedisRateLimiter rateLimiter(ReactiveStringRedisTemplate template, SessionProperties settings,
                                        @Value("${orchestrator.rate.window}") Duration window,
                                        @Value("${orchestrator.rate.ip-limit}") int ipLimit,
                                        @Value("${orchestrator.rate.account-limit}") int accountLimit,
                                        @Value("${orchestrator.rate.start-limit}") int startLimit) {
        return new RedisRateLimiter(template, window, settings.timeout(), ipLimit, accountLimit, startLimit);
    }

    static Mono<Void> admit(ServerWebExchange exchange, Mono<Long> retryAfter) {
        return retryAfter.flatMap(seconds -> {
            if (seconds == 0) return Mono.empty();
            exchange.getResponse().getHeaders().set(HttpHeaders.RETRY_AFTER, seconds.toString());
            return Mono.error(new ResponseStatusException(TOO_MANY_REQUESTS));
        });
    }

    @Bean
    SecurityWebFilterChain security(ServerHttpSecurity http) {
        // CSRF проверяется до маршрутизации по Origin и токену из зашифрованной сессии.
        return http.csrf(ServerHttpSecurity.CsrfSpec::disable).httpBasic(ServerHttpSecurity.HttpBasicSpec::disable)
                .formLogin(ServerHttpSecurity.FormLoginSpec::disable).logout(ServerHttpSecurity.LogoutSpec::disable)
                .requestCache(ServerHttpSecurity.RequestCacheSpec::disable)
                .securityContextRepository(NoOpServerSecurityContextRepository.getInstance())
                .addFilterAt(this::filter, SecurityWebFiltersOrder.AUTHENTICATION)
                .authorizeExchange(exchange -> exchange.pathMatchers("/api/v1/**", "/actuator/health/**", "/actuator/prometheus").permitAll()
                        .anyExchange().denyAll()).build();
    }

    private Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        var request = exchange.getRequest();
        var resource = request.getPath().pathWithinApplication();
        String path = resource.value();
        if (path.equals("/actuator/health") || path.startsWith("/actuator/health/") || path.equals("/actuator/prometheus")) return chain.filter(exchange);
        if (!path.startsWith("/api/v1/")) return problem(exchange, FORBIDDEN, "FORBIDDEN");
        boolean post = request.getMethod() == HttpMethod.POST;
        if (post && !List.of(settings.origin()).equals(request.getHeaders().get(HttpHeaders.ORIGIN))) {
            return problem(exchange, FORBIDDEN, "ORIGIN_INVALID");
        }
        boolean logout = path.equals("/api/v1/session/logout") && post;
        boolean login = path.equals("/api/v1/session") && post;
        Mono<Void> check = login ? Mono.empty() : Mono.defer(() -> {
            String key = SessionController.currentKey(exchange);
            return read(key).flatMap(session -> {
                if (post) {
                    var csrf = request.getHeaders().get("X-CSRF-Token");
                    if (csrf == null || csrf.size() != 1 || !MessageDigest.isEqual(
                            csrf.getFirst().getBytes(UTF_8), session.csrf().getBytes(UTF_8))) {
                        return Mono.error(new ResponseStatusException(FORBIDDEN, "CSRF_INVALID"));
                    }
                }
                if (logout) return Mono.empty();
                return current(key, session).flatMap(active -> identity.verify(active.access()).doOnNext(jwt -> {
                    if (!active.subject().equals(jwt.getSubject()) || !active.sid().equals(jwt.getClaimAsString("sid"))) {
                        throw new ResponseStatusException(UNAUTHORIZED);
                    }
                    if (!authorized(jwt, request.getMethod(), resource)) {
                        throw new ResponseStatusException(FORBIDDEN);
                    }
                    exchange.getAttributes().put(SessionController.SESSION, active);
                }).then(Mono.defer(() -> post && START.matches(resource)
                        ? admit(exchange, limits.start(active.subject())) : Mono.empty())));
            });
        });
        return policy.request(check.timeout(settings.timeout()).then(Mono.defer(() -> chain.filter(exchange))))
                .onErrorResume(ResponseStatusException.class, error -> {
                    var status = HttpStatus.valueOf(error.getStatusCode().value());
                    String code = switch (status) {
                        case TOO_MANY_REQUESTS -> "RATE_LIMITED";
                        case NOT_FOUND -> exchange.getRequest().getPath().value().startsWith("/api/v1/agent-updates/")
                                ? "OPERATION_NOT_FOUND" : "DEVICE_NOT_FOUND";
                        case CONFLICT -> error.getReason() != null && Set.of("IDEMPOTENCY_CONFLICT", "DEVICE_UPDATE_IN_PROGRESS").contains(error.getReason())
                                ? error.getReason() : "INTERNAL_ERROR";
                        case BAD_REQUEST -> "EVENT_QUERY_INVALID".equals(error.getReason()) ? "EVENT_QUERY_INVALID" : "VALIDATION_FAILED";
                        case UNAUTHORIZED -> "INVALID_CREDENTIALS".equals(error.getReason()) ? "INVALID_CREDENTIALS" : "UNAUTHORIZED";
                        case FORBIDDEN -> "CSRF_INVALID".equals(error.getReason()) ? "CSRF_INVALID" : "FORBIDDEN";
                        case SERVICE_UNAVAILABLE -> "REMOTE_LOGOUT_UNCONFIRMED".equals(error.getReason())
                                ? "REMOTE_LOGOUT_UNCONFIRMED" : "DEPENDENCY_UNAVAILABLE";
                        default -> status.is4xxClientError() ? "VALIDATION_FAILED" : "INTERNAL_ERROR";
                    };
                    return problem(exchange, status, code);
                })
                .onErrorResume(jakarta.validation.ConstraintViolationException.class,
                        error -> problem(exchange, BAD_REQUEST, "VALIDATION_FAILED"))
                .onErrorResume(Exception.class, error -> problem(exchange, SERVICE_UNAVAILABLE, "DEPENDENCY_UNAVAILABLE"));
    }

    private boolean authorized(Jwt jwt, HttpMethod method, PathContainer path) {
        if (method == HttpMethod.GET) {
            if (path.value().equals("/api/v1/session")) return true;
            if (DEVICE.matches(path) || WITH_EVENTS.matches(path)) return hasRole(jwt, "devices.read");
            if (STATUS.matches(path)) return hasRole(jwt, "agents.update");
        }
        return method == HttpMethod.POST && START.matches(path) && hasRole(jwt, "agents.update");
    }

    private boolean hasRole(Jwt jwt, String role) {
        Map<String, Object> realm = jwt.getClaimAsMap("realm_access");
        return realm != null && realm.get("roles") instanceof Collection<?> roles && roles.contains(role);
    }

    private Mono<BrowserSession> read(String key) {
        return redis.read(key).map(value -> mapper.readValue(value, BrowserSession.class))
                .filter(session -> session.deadline().isAfter(Instant.now()))
                .switchIfEmpty(Mono.error(new ResponseStatusException(UNAUTHORIZED)));
    }

    private Mono<BrowserSession> current(String key, BrowserSession old) {
        if (old.expiresAt().isAfter(Instant.now().plus(settings.refreshSkew()))) return Mono.just(old);
        String lease = key + ":refresh";
        String owner = SessionController.randomId();
        return Mono.usingWhen(redis.acquire(lease, owner, settings.lease()), acquired -> {
            if (!acquired) return read(key).filter(newer -> newer.generation() > old.generation())
                    .repeatWhenEmpty(repeats -> repeats.delayElements(settings.lease().dividedBy(100)));
            return read(key).flatMap(latest -> {
                if (latest.generation() != old.generation()) return Mono.just(latest);
                return identity.refresh(latest).flatMap(next -> redis.replace(key, mapper.writeValueAsString(latest),
                                mapper.writeValueAsString(next), Duration.between(Instant.now(), next.deadline()))
                        .flatMap(saved -> saved ? Mono.just(next) : Mono.error(new ResponseStatusException(UNAUTHORIZED))));
            });
        }, acquired -> acquired ? redis.release(lease, owner) : Mono.empty());
    }

    private Mono<Void> problem(ServerWebExchange exchange, HttpStatus status, String code) {
        var response = exchange.getResponse();
        if (response.isCommitted()) return Mono.error(new ResponseStatusException(status));
        response.setStatusCode(status);
        response.getHeaders().setContentType(MediaType.APPLICATION_PROBLEM_JSON);
        response.getHeaders().setCacheControl(CacheControl.noStore());
        var traceId = ServerRequestObservationContext.findCurrent(exchange.getAttributes())
                .map(context -> context.<TracingContext>get(TracingContext.class))
                .map(TracingContext::getSpan)
                .map(span -> span.context().traceId())
                .orElseGet(() -> UUID.randomUUID().toString().replace("-", ""));
        var problem = ProblemDetail.forStatus(status);
        problem.setType(java.net.URI.create("urn:iot-platform:problem:" + code));
        problem.setProperty("code", code);
        problem.setProperty("traceId", traceId);
        byte[] bytes = mapper.writeValueAsBytes(problem);
        return response.writeWith(Mono.just(response.bufferFactory().wrap(bytes)));
    }
}
