package com.github.gluhov.iotplatform.orchestrator.config;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.context.PropertyPlaceholderAutoConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import static org.junit.jupiter.api.Assertions.assertFalse;

class SagaConfigurationTest {
    @Test
    void givenSagaDisabled_whenRefreshing_thenSagaConfigurationIsNotLoaded() {
        try (var context = new AnnotationConfigApplicationContext()) {
            context.register(PropertyPlaceholderAutoConfiguration.class);
            context.getEnvironment().getPropertySources().addFirst(
                    new org.springframework.core.env.MapPropertySource("test", java.util.Map.of("saga.enabled", "false")));
            context.register(SagaConfiguration.class);
            context.refresh();
            assertFalse(context.containsBean("sagaProcessor"));
            assertFalse(context.containsBean("sagaScheduler"));
        }
    }
}
