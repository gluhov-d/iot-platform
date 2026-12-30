package com.github.gluhov.iotplatform.orchestrator.adapter.out.auth;

import com.github.gluhov.iotplatform.orchestrator.config.SessionProperties;
import com.github.gluhov.iotplatform.orchestrator.config.OutboundPolicy;
import com.github.gluhov.iotplatform.orchestrator.domain.model.BrowserSession;
import org.springframework.http.HttpStatus;
import org.springframework.security.oauth2.jwt.*;
import org.springframework.stereotype.Component;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;
import org.springframework.web.reactive.function.BodyInserters;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.Objects;

@Component
public class BrowserIdentityClient {
    private final WebClient client;
    private final SessionProperties properties;
    private final ReactiveJwtDecoder decoder;

    private final OutboundPolicy policy;

    public BrowserIdentityClient(WebClient.Builder builder, SessionProperties properties, OutboundPolicy policy) {
        this.policy = policy;
        this.properties = properties;
        String endpoint = properties.issuer() + "/protocol/openid-connect";
        this.client = builder.baseUrl(endpoint).build();
        var jwt = NimbusReactiveJwtDecoder.withJwkSetUri(endpoint + "/certs").build();
        jwt.setJwtValidator(JwtValidators.createDefaultWithIssuer(properties.issuer()));
        this.decoder = jwt;
    }

    private MultiValueMap<String, String> form() {
        var form = new LinkedMultiValueMap<String, String>();
        form.add("client_id", properties.clientId());
        form.add("client_secret", properties.clientSecret());
        return form;
    }

    public Mono<BrowserSession> login(String username, String password, String csrf) {
        var form = form();
        form.add("grant_type", "password");
        form.add("username", username);
        form.add("password", password);
        form.add("scope", "openid");
        return grant(form, csrf, 0, Instant.now().plus(properties.ttl()));
    }

    public Mono<BrowserSession> refresh(BrowserSession previous) {
        var form = form();
        form.add("grant_type", "refresh_token");
        form.add("refresh_token", previous.refresh());
        return grant(form, previous.csrf(), previous.generation() + 1, previous.deadline())
                .filter(next -> next.subject().equals(previous.subject()) && next.sid().equals(previous.sid()))
                .switchIfEmpty(Mono.error(new ResponseStatusException(HttpStatus.UNAUTHORIZED)));
    }

    private record OAuthError(String error) {}

    private record Grant(String access_token, String refresh_token, long refresh_expires_in) {
        @Override public String toString() { return "Grant[скрыто]"; }
    }

    private Mono<BrowserSession> grant(MultiValueMap<String, String> form, String csrf, long generation, Instant deadline) {
        return policy.call("keycloak", false, () -> client.post().uri("/token")
                .body(BodyInserters.fromFormData(form)).exchangeToMono(response -> {
            if (response.statusCode().is2xxSuccessful()) return response.bodyToMono(Grant.class);
            // Неверный секрет самого клиента не является ошибкой пароля пользователя.
            if (response.statusCode().value() == 400 || response.statusCode().value() == 401) {
                return response.bodyToMono(OAuthError.class)
                        .filter(error -> "invalid_grant".equals(error.error()))
                        .flatMap(error -> Mono.<Grant>error(new ResponseStatusException(HttpStatus.UNAUTHORIZED,
                                generation == 0 ? "INVALID_CREDENTIALS" : "UNAUTHORIZED")))
                        .switchIfEmpty(Mono.error(new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE)));
            }
            return Mono.error(new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE));
        })).filter(grant -> grant.refresh_token() != null && grant.refresh_expires_in() > 0)
                .switchIfEmpty(Mono.error(new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE)))
                .flatMap(grant -> verify(grant.access_token()).map(jwt -> {
                    Instant refreshEnd = Instant.now().plusSeconds(grant.refresh_expires_in());
                    return new BrowserSession(jwt.getSubject(), jwt.getClaimAsString("sid"), grant.access_token(),
                            grant.refresh_token(), generation, csrf, jwt.getExpiresAt(),
                            deadline.isBefore(refreshEnd) ? deadline : refreshEnd);
                })).timeout(properties.timeout());
    }

    public Mono<Jwt> verify(String access) {
        // Проверка подписи и загрузка ключей JWKS проходят через bulkhead и breaker Keycloak.
        return policy.call("keycloak", false, () -> decoder.decode(access)
                        .onErrorMap(BadJwtException.class, error -> new ResponseStatusException(HttpStatus.UNAUTHORIZED))
                        .timeout(properties.timeout()))
                .filter(jwt -> properties.clientId().equals(jwt.getClaimAsString("azp"))
                        && jwt.getAudience() != null && jwt.getAudience().contains(properties.clientId())
                        && Objects.nonNull(jwt.getSubject()) && jwt.hasClaim("sid")
                        && jwt.getExpiresAt() != null && jwt.getExpiresAt().isAfter(Instant.now()))
                .switchIfEmpty(Mono.error(new ResponseStatusException(HttpStatus.UNAUTHORIZED)));
    }

    public Mono<Void> logout(BrowserSession session) {
        var form = form();
        form.add("refresh_token", session.refresh());
        return policy.call("keycloak", false, () -> client.post().uri("/logout").body(BodyInserters.fromFormData(form))
                .exchangeToMono(response -> response.statusCode().is2xxSuccessful() ? response.releaseBody()
                        : Mono.<Void>error(new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE))))
                .timeout(properties.timeout());
    }
}
