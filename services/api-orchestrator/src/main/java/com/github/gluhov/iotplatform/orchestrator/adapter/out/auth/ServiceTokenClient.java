package com.github.gluhov.iotplatform.orchestrator.adapter.out.auth;

import java.time.Duration;
import com.github.gluhov.iotplatform.orchestrator.config.OutboundPolicy;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.http.MediaType;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder;
import org.springframework.web.reactive.function.BodyInserters;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

/** Один запрос к Keycloak на аудиторию, включая конкурентные подписки. */
public final class ServiceTokenClient {
    private static final Set<String> ALLOWED_AUDIENCES = Set.of("device-service", "event-service", "router-manager");
    private final WebClient webClient;
    private final String tokenUri;
    private final String clientId;
    private final String clientSecret;
    private final Duration expirySkew;
    private final Duration timeout;
    private final ReactiveJwtDecoder jwtDecoder;
    private final OutboundPolicy policy;
    private final Map<String, Mono<Cached>> cache = new ConcurrentHashMap<>();

    public ServiceTokenClient(WebClient client, String tokenUri, String clientId, String clientSecret,
                              Duration skew, Duration timeout, ReactiveJwtDecoder decoder, OutboundPolicy policy) {
        this.policy = policy;
        this.webClient = client;
        this.tokenUri = tokenUri;
        this.clientId = clientId;
        this.clientSecret = clientSecret;
        this.expirySkew = skew;
        this.timeout = timeout;
        this.jwtDecoder = decoder;
    }

    public Mono<String> token(String audience) {
        if (!ALLOWED_AUDIENCES.contains(audience))
            return Mono.error(new IllegalArgumentException("unsupported service audience"));
        return cache.computeIfAbsent(audience, key -> policy.call("keycloak", false, () -> request(key))
                .cache(token -> token.remaining(expirySkew),
                        error -> Duration.ZERO, () -> Duration.ZERO)).map(Cached::value);
    }

    private Mono<Cached> request(String audience) {
        return webClient.post().uri(tokenUri).contentType(MediaType.APPLICATION_FORM_URLENCODED)
                .body(BodyInserters.fromFormData("grant_type", "client_credentials")
                        .with("client_id", clientId).with("client_secret", clientSecret)
                        .with("scope", "access-" + audience))
                .retrieve().bodyToMono(TokenResponse.class)
                .flatMap(response -> jwtDecoder.decode(response.accessToken())
                        .map(jwt -> validate(audience, response.accessToken(), jwt)))
                .switchIfEmpty(Mono.error(new IllegalArgumentException("empty token response"))).timeout(timeout);
    }

    private Cached validate(String audience, String token, Jwt jwt) {
        Object audClaim = jwt.getClaims().get("aud");
        if (!(audClaim instanceof java.util.Collection<?> audiences) || audiences.size() != 1
                || !audiences.contains(audience))
            throw new IllegalArgumentException("service token audience is invalid");
        if (!clientId.equals(jwt.getClaimAsString("azp")))
            throw new IllegalArgumentException("service token authorized party is invalid");
        Instant expiry = jwt.getExpiresAt();
        if (expiry == null || !expiry.isAfter(Instant.now().plus(expirySkew)))
            throw new IllegalArgumentException("service token is expired or expires too soon");
        return new Cached(token, expiry);
    }

    private record Cached(String value, Instant expiresAt) {
        Duration remaining(Duration skew) {
            var ttl = Duration.between(Instant.now().plus(skew), expiresAt);
            return ttl.isNegative() ? Duration.ZERO : ttl;
        }
        @Override public String toString() { return "Cached[скрыто]"; }
    }
    private record TokenResponse(String access_token) {
        @Override public String toString() { return "TokenResponse[скрыто]"; }
        String accessToken() { return access_token; }
    }
}
