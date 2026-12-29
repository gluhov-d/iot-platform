package com.github.gluhov.iotplatform.eventservice.adapter.in.http;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.core.*;
import org.springframework.security.oauth2.jwt.*;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestTemplate;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;

@Configuration(proxyBeanMethods = false)
class EventSecurity {
    private static final String CLIENT = "api-orchestrator-internal";
    private static final String TARGET = "event-service";

    static String sourceSystem() {
        if (SecurityContextHolder.getContext().getAuthentication() instanceof JwtAuthenticationToken token
                && CLIENT.equals(token.getToken().getClaimAsString("azp"))) return "api-orchestrator";
        throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    }

    @Bean JwtDecoder decoder(@Value("${spring.security.oauth2.resourceserver.jwt.issuer-uri}") String issuer,
                             @Value("${spring.security.oauth2.resourceserver.jwt.jwk-connect-timeout}") Duration connectTimeout,
                             @Value("${spring.security.oauth2.resourceserver.jwt.jwk-read-timeout}") Duration readTimeout) {
        var requestFactory = new SimpleClientHttpRequestFactory();
        requestFactory.setConnectTimeout(connectTimeout);
        requestFactory.setReadTimeout(readTimeout);
        var restOperations = new RestTemplate(requestFactory);
        var decoder = NimbusJwtDecoder.withJwkSetUri(issuer + "/protocol/openid-connect/certs")
                .restOperations(restOperations).build();
        decoder.setJwtValidator(new DelegatingOAuth2TokenValidator<>(JwtValidators.createDefaultWithIssuer(issuer),
                jwt -> CLIENT.equals(jwt.getClaimAsString("azp")) && CLIENT.equals(jwt.getClaimAsString("client_id"))
                        && jwt.getSubject() != null && jwt.getExpiresAt() != null && !jwt.hasClaim("sid")
                        && List.of(TARGET).equals(jwt.getAudience()) ? OAuth2TokenValidatorResult.success()
                        : OAuth2TokenValidatorResult.failure(new OAuth2Error(OAuth2ErrorCodes.INVALID_TOKEN))));
        return decoder;
    }

    private static List<GrantedAuthority> roles(Jwt jwt) {
        Map<String, Object> access = jwt.getClaimAsMap("resource_access");
        if (access == null || !(access.get(TARGET) instanceof Map<?, ?> target)
                || !(target.get("roles") instanceof Collection<?> values)) return List.of();
        return List.of("events.read", "events.write").stream().filter(values::contains)
                .<GrantedAuthority>map(SimpleGrantedAuthority::new).toList();
    }

    @Bean SecurityFilterChain filterChain(HttpSecurity http, EventProblems problems) throws Exception {
        // Служебный API не принимает cookie и не создаёт сессию.
        return http.csrf(csrf -> csrf.disable()).sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(auth -> auth.requestMatchers("/actuator/health", "/actuator/health/**", "/actuator/prometheus").permitAll()
                        .requestMatchers(HttpMethod.GET, "/api/v1/events/*", "/api/v1/devices/*/events").hasAuthority("events.read")
                        .requestMatchers(HttpMethod.POST, "/api/v1/events").hasAuthority("events.write").anyRequest().denyAll())
                .oauth2ResourceServer(oauth -> oauth.jwt(jwt -> jwt.jwtAuthenticationConverter(
                        token -> new JwtAuthenticationToken(token, roles(token))))
                        .authenticationEntryPoint((req, res, ex) -> problems.security(res, HttpStatus.UNAUTHORIZED))
                        .accessDeniedHandler((req, res, ex) -> problems.security(res, HttpStatus.FORBIDDEN)))
                .exceptionHandling(ex -> ex.authenticationEntryPoint((req, res, error) -> problems.security(res, HttpStatus.UNAUTHORIZED)))
                .build();
    }
}
