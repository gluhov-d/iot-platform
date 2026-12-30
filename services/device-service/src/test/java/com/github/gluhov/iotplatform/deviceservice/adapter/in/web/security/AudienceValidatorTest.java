package com.github.gluhov.iotplatform.deviceservice.adapter.in.web.security;

import org.junit.jupiter.api.Test;
import org.springframework.security.oauth2.jwt.Jwt;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class AudienceValidatorTest {

    private final AudienceValidator validator = new AudienceValidator("device-service");

    @Test
    void givenAudienceContainsDeviceService_whenValidate_thenNoErrors() {
        assertThat(validator.validate(token(List.of("account", "device-service"))).hasErrors()).isFalse();
    }

    @Test
    void givenNoAudience_whenValidate_thenInvalidToken() {
        var result = validator.validate(token(null));
        assertThat(result.hasErrors()).isTrue();
        assertThat(result.getErrors().iterator().next().getErrorCode()).isEqualTo("invalid_token");
    }

    @Test
    void givenOtherAudienceOnly_whenValidate_thenInvalidToken() {
        assertThat(validator.validate(token(List.of("account"))).hasErrors()).isTrue();
    }

    @Test
    void givenOrchestrator_whenTargetIsDeviceService_thenNoErrors() {
        assertThat(validator.validate(token(List.of("device-service"), "api-orchestrator-internal")).hasErrors()).isFalse();
    }

    @Test
    void givenOrchestratorAudienceWithAdditionalAudience_whenValidate_thenInvalidToken() {
        assertThat(validator.validate(token(List.of("device-service", "account"), "api-orchestrator-internal")).hasErrors()).isTrue();
        assertThat(validator.validate(token(List.of("api-orchestrator-internal"), "api-orchestrator-internal")).hasErrors()).isTrue();
    }

    private static Jwt token(List<String> audience) {
        return token(audience, null);
    }

    private static Jwt token(List<String> audience, String clientId) {
        var builder = Jwt.withTokenValue("token")
                .header("alg", "RS256")
                .subject("svc")
                .issuedAt(Instant.now())
                .expiresAt(Instant.now().plusSeconds(300));
        if (audience != null) {
            builder.audience(audience);
        }
        if (clientId != null) {
            builder.claim("client_id", clientId);
        }
        return builder.build();
    }
}
