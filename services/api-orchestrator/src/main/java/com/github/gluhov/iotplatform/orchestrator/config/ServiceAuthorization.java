package com.github.gluhov.iotplatform.orchestrator.config;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.auth.ServiceTokenClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.NimbusReactiveJwtDecoder;
import org.springframework.web.reactive.function.client.WebClient;

@Configuration(proxyBeanMethods = false)
class ServiceAuthorization {
    @Bean
    ServiceTokenClient serviceTokenClient(WebClient.Builder builder, SessionProperties properties, OutboundPolicy policy,
            @Value("${internal.client-id}") String clientId, @Value("${internal.client-secret}") String secret) {
        String endpoint = properties.issuer() + "/protocol/openid-connect";
        var decoder = NimbusReactiveJwtDecoder.withJwkSetUri(endpoint + "/certs").build();
        decoder.setJwtValidator(JwtValidators.createDefaultWithIssuer(properties.issuer()));
        return new ServiceTokenClient(builder.build(), endpoint + "/token", clientId, secret,
                properties.refreshSkew(), properties.timeout(), decoder, policy);
    }
}
