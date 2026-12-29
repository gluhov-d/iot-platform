package com.github.gluhov.iotplatform.eventservice;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(useMainMethod = SpringBootTest.UseMainMethod.ALWAYS,
        webEnvironment = SpringBootTest.WebEnvironment.MOCK,
        properties = {"spring.autoconfigure.exclude=org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration",
                "spring.security.oauth2.resourceserver.jwt.issuer-uri=http://127.0.0.1:1/realms/iot-platform",
                "spring.security.oauth2.resourceserver.jwt.jwk-connect-timeout=2s",
                "spring.security.oauth2.resourceserver.jwt.jwk-read-timeout=2s",
                "events.topic=events", "events.publish-timeout=2s", "events.default-limit=50",
                "SCHEMA_REGISTRY_URL=http://127.0.0.1:1", "EVENT_KAFKA_MAX_BLOCK_MS=1000",
                "EVENT_KAFKA_DELIVERY_TIMEOUT_MS=3000", "EVENT_KAFKA_REQUEST_TIMEOUT_MS=1000"})
class EventServiceApplicationTest {
    @org.springframework.test.context.bean.override.mockito.MockitoBean
    org.springframework.jdbc.core.JdbcTemplate jdbc;

    @org.springframework.test.context.DynamicPropertySource
    static void cursorKey(org.springframework.test.context.DynamicPropertyRegistry properties) {
        String key = java.util.Base64.getEncoder().encodeToString(new java.security.SecureRandom().generateSeed(32));
        properties.add("events.cursor-key", () -> key);
        properties.add("events.clickhouse.max-execution-time-seconds", () -> 3);
        properties.add("events.clickhouse.max-rows-to-read", () -> 1_000_000);
        properties.add("events.clickhouse.max-bytes-to-read", () -> 67_108_864);
    }

    @Test
    void givenApplication_whenMainRuns_thenContextIsActive(@Autowired ConfigurableApplicationContext context) {
        assertThat(context.isActive()).isTrue();
        assertThat(context.getBean(EventServiceApplication.class)).isNotNull();
    }
}
