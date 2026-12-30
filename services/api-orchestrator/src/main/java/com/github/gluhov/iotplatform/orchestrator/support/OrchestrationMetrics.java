package com.github.gluhov.iotplatform.orchestrator.support;

import io.github.resilience4j.bulkhead.Bulkhead;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/** Метрики саги и circuit breaker-ов без идентификаторов операций в labels. */
@Component
public final class OrchestrationMetrics {
    private final MeterRegistry registry;
    private final AtomicInteger pendingManualReview = new AtomicInteger();
    private final ConcurrentHashMap<String, String> breakerStates = new ConcurrentHashMap<>();

    public OrchestrationMetrics(MeterRegistry registry) {
        this.registry = registry;
        Gauge.builder("orchestration.manual.review", pendingManualReview, AtomicInteger::get)
                .description("Количество операций в MANUAL_REVIEW")
                .register(registry);
    }

    public void transition(String status, String step) {
        registry.counter("orchestration.saga.transitions", "status", status, "step", step).increment();
    }

    public void compensation(String step, String outcome) {
        registry.counter("orchestration.compensations", "step", step, "outcome", outcome).increment();
    }

    public void pendingManualReview(int count) {
        if (count < 0) throw new IllegalArgumentException("Число операций не может быть отрицательным");
        pendingManualReview.set(count);
    }

    public void breakerState(String dependency, String state) {
        breakerStates.put(dependency, state);
        Gauge.builder("orchestration.breaker.state", breakerStates,
                        states -> state.equals(states.get(dependency)) ? 1 : 0)
                .tags(Tags.of("dependency", dependency, "state", state))
                .register(registry);
    }

    public void observeBulkhead(String dependency, Bulkhead bulkhead) {
        Gauge.builder("orchestration.bulkhead.active.calls", bulkhead,
                        value -> value.getMetrics().getMaxAllowedConcurrentCalls()
                                - value.getMetrics().getAvailableConcurrentCalls())
                .tag("dependency", dependency)
                .description("Число занятых слотов bulkhead исходящей зависимости")
                .register(registry);
        Gauge.builder("orchestration.bulkhead.max.allowed.calls", bulkhead,
                        value -> value.getMetrics().getMaxAllowedConcurrentCalls())
                .tag("dependency", dependency)
                .description("Максимальное число одновременных вызовов bulkhead")
                .register(registry);
    }

    public void bulkheadRejected(String dependency) {
        registry.counter("orchestration.bulkhead.rejected", "dependency", dependency).increment();
    }
}
