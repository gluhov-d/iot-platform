package com.github.gluhov.iotplatform.orchestrator.support;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class OrchestrationMetricsTest {
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final OrchestrationMetrics metrics = new OrchestrationMetrics(registry);

    @Test
    void givenSagaStep_whenTransitionRecorded_thenCounterUsesStatusAndStep() {
        metrics.transition("SET_PENDING", "SET");
        assertThat(registry.get("orchestration.saga.transitions").tag("status", "SET_PENDING")
                .tag("step", "SET").counter().count()).isEqualTo(1);
    }

    @Test
    void givenCompensation_whenRecorded_thenCounterUsesStepAndOutcome() {
        metrics.compensation("RESTORE", "CONFIRMED");
        assertThat(registry.get("orchestration.compensations").tag("step", "RESTORE")
                .tag("outcome", "CONFIRMED").counter().count()).isEqualTo(1);
    }

    @Test
    void givenPendingOperations_whenUpdated_thenManualReviewGaugeReflectsCurrentDurableCount() {
        metrics.pendingManualReview(3);
        assertThat(registry.get("orchestration.manual.review").gauge().value()).isEqualTo(3);
        metrics.pendingManualReview(1);
        assertThat(registry.get("orchestration.manual.review").gauge().value()).isEqualTo(1);
    }

    @Test
    void givenBreakerState_whenChanged_thenStateGaugeIsOneHot() {
        metrics.breakerState("event-service", "CLOSED");
        metrics.breakerState("event-service", "OPEN");
        assertThat(registry.get("orchestration.breaker.state").tag("dependency", "event-service")
                .tag("state", "CLOSED").gauge().value()).isZero();
        assertThat(registry.get("orchestration.breaker.state").tag("dependency", "event-service")
                .tag("state", "OPEN").gauge().value()).isEqualTo(1);
    }
}
