package com.github.gluhov.iotplatform.deviceservice.adapter.in.web.security;

import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2ErrorCodes;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult;
import org.springframework.security.oauth2.jwt.Jwt;

/** Токен выдан для device-service: в aud есть наша аудитория. Без неё - 401 (FR-009). */
public class AudienceValidator implements OAuth2TokenValidator<Jwt> {

    private final String audience;

    public AudienceValidator(String audience) {
        this.audience = audience;
    }

    @Override
    public OAuth2TokenValidatorResult validate(Jwt token) {
        boolean orchestrator = ServiceAccountValidator.ORCHESTRATOR.equals(token.getClaimAsString("client_id"));
        if (token.getAudience() != null && token.getAudience().contains(audience)
                && (!orchestrator || token.getAudience().size() == 1)) {
            return OAuth2TokenValidatorResult.success();
        }
        return OAuth2TokenValidatorResult.failure(new OAuth2Error(OAuth2ErrorCodes.INVALID_TOKEN,
                "The token is not issued for this service", null));
    }
}
