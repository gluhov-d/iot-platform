package com.github.gluhov.iotplatform.orchestrator.config;

import com.github.gluhov.iotplatform.orchestrator.support.OrchestrationMetrics;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class OutboundPolicyMetricsTest {
    @Test
    void givenSaturatedBulkhead_whenSecondCallIsRejected_thenPrometheusScrapeShowsLoadRejectionAndRelease() {
        var registry = prometheusRegistry();
        var metrics = new OrchestrationMetrics(registry);
        var policy = new OutboundPolicy(new ResilienceConfiguration(
                Duration.ofSeconds(5), Duration.ofMillis(10), Duration.ofSeconds(5), Duration.ofSeconds(4),
                1, 10, 50, Duration.ofSeconds(10), 1, Duration.ofMillis(10), 0.3));
        policy.observe(metrics);

        var held = policy.call("event-service", false, Mono::<String>never).subscribe();
        try {
            var dependency = registry.get("orchestration.bulkhead.active.calls")
                    .tag("dependency", "event-service").gauge();
            var maximum = registry.get("orchestration.bulkhead.max.allowed.calls")
                    .tag("dependency", "event-service").gauge();
            assertThat(dependency.value()).isEqualTo(1);
            assertThat(maximum.value()).isEqualTo(1);

            StepVerifier.create(policy.call("event-service", true, () -> Mono.just("rejected")))
                    .expectError(BulkheadFullException.class).verify(Duration.ofSeconds(1));
            assertThat(registry.get("orchestration.bulkhead.rejected").tag("dependency", "event-service")
                    .counter().count()).isEqualTo(1);
            assertThat(dependency.value()).isEqualTo(1);
        } finally {
            held.dispose();
        }

        assertThat(registry.get("orchestration.bulkhead.active.calls").tag("dependency", "event-service")
                .gauge().value()).isZero();
        StepVerifier.create(policy.call("event-service", false, () -> Mono.just("released")))
                .expectNext("released").verifyComplete();

        String scrape = scrape(registry);
        assertThat(scrape).contains("orchestration_bulkhead_active_calls{dependency=\"event-service\"} 0.0");
        assertThat(scrape).contains("orchestration_bulkhead_max_allowed_calls{dependency=\"event-service\"} 1.0");
        assertThat(scrape).contains("orchestration_bulkhead_rejected_total{dependency=\"event-service\"} 1.0");
    }

    private static MeterRegistry prometheusRegistry() {
        try {
            Class<?> configType = Class.forName("io.micrometer.prometheusmetrics.PrometheusConfig");
            Object config = configType.getField("DEFAULT").get(null);
            Class<?> registryType = Class.forName("io.micrometer.prometheusmetrics.PrometheusMeterRegistry");
            return (MeterRegistry) registryType.getConstructor(configType).newInstance(config);
        } catch (ReflectiveOperationException error) {
            throw new AssertionError("PrometheusMeterRegistry is required on the test runtime classpath", error);
        }
    }

    private static String scrape(MeterRegistry registry) {
        try {
            return (String) registry.getClass().getMethod("scrape").invoke(registry);
        } catch (ReflectiveOperationException error) {
            throw new AssertionError("Could not scrape PrometheusMeterRegistry", error);
        }
    }
}
