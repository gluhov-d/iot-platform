package com.github.gluhov.iotplatform.orchestrator.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;

@Validated
@ConfigurationProperties("session")
public record SessionProperties(@NotBlank String issuer, @NotBlank String clientId, @NotBlank String clientSecret,
        @NotBlank String origin, @NotBlank String key, @NotNull Duration timeout, @NotNull Duration ttl,
        @NotNull Duration refreshSkew, @NotNull Duration lease) {
    @Override public String toString() { return "SessionProperties[скрыто]"; }
}
