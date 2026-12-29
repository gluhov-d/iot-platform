package com.github.gluhov.iotplatform.orchestrator.config;

import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.reactor.bulkhead.operator.BulkheadOperator;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

@Component
public final class OutboundPolicy {
    /** Отказ до отправки: вызов не был сделан (breaker, bulkhead или не получен служебный токен). */
    public static final class NotSentException extends RuntimeException {
        public NotSentException(String message, Throwable cause) { super(message, cause); }
    }

    /** Доказанный отказ до отправки, отличный от неизвестного исхода после отправки. */
    public static boolean notSent(Throwable error) {
        Throwable cause = reactor.core.Exceptions.unwrap(error);
        return cause instanceof CallNotPermittedException || cause instanceof BulkheadFullException
                || cause instanceof NotSentException;
    }

    private record Policy(Bulkhead bulkhead, CircuitBreaker breaker) {}
    private static final Object DEADLINE = new Object();
    private final Map<String, Policy> policies = new HashMap<>();
    private final ResilienceConfiguration settings;
    private com.github.gluhov.iotplatform.orchestrator.support.OrchestrationMetrics metrics;

    public OutboundPolicy(ResilienceConfiguration settings) {
        this.settings = settings;
        var bulkhead = BulkheadConfig.custom().maxConcurrentCalls(settings.concurrency())
                .maxWaitDuration(Duration.ZERO).build();
        var breaker = CircuitBreakerConfig.custom().slidingWindowSize(settings.windowSize())
                .minimumNumberOfCalls(settings.windowSize()).failureRateThreshold(settings.failureThreshold())
                .waitDurationInOpenState(settings.openDuration()).ignoreException(OutboundPolicy::clientError).build();
        for (String name : List.of("keycloak", "device-service", "event-service", "router-manager")) {
            policies.put(name, new Policy(Bulkhead.of(name, bulkhead), CircuitBreaker.of(name, breaker)));
        }
    }

    @org.springframework.beans.factory.annotation.Autowired
    void observe(com.github.gluhov.iotplatform.orchestrator.support.OrchestrationMetrics metrics) {
        this.metrics = metrics;
        policies.forEach((name, policy) -> {
            metrics.breakerState(name, policy.breaker().getState().name());
            metrics.observeBulkhead(name, policy.bulkhead());
            policy.breaker().getEventPublisher().onStateTransition(event ->
                    metrics.breakerState(name, event.getStateTransition().getToState().name()));
        });
    }

    public <T> Mono<T> request(Mono<T> work) {
        return Mono.deferContextual(context -> {
            long deadline = context.getOrDefault(DEADLINE, deadline(settings.deadline()));
            return bounded(work.contextWrite(ctx -> ctx.put(DEADLINE, deadline)), deadline);
        });
    }

    public <T> Mono<T> call(String dependency, boolean read, Supplier<Mono<T>> work) {
        Policy policy = policies.get(dependency);
        if (policy == null) return Mono.error(new IllegalArgumentException("Неизвестная зависимость"));
        return Mono.deferContextual(context -> {
            Long parent = context.hasKey(DEADLINE) ? context.get(DEADLINE) : null;
            // Дочерний вызов заканчивается раньше внешнего дедлайна: остаётся запас на сборку частичного ответа.
            long deadline = parent != null ? parent - settings.reserve().toNanos() : deadline(settings.backgroundBudget());
            Mono<T> attempt = Mono.defer(() -> bounded(Mono.defer(work).timeout(settings.attemptTimeout()), deadline));
            if (read && settings.maxAttempts() > 1) {
                attempt = attempt.retryWhen(Retry.backoff(settings.maxAttempts() - 1L, settings.retryBase())
                        .jitter(settings.jitter()).filter(OutboundPolicy::transientFailure)
                        .onRetryExhaustedThrow((spec, signal) -> signal.failure()));
            }
            // Одна аренда и один исход на весь вызов, включая паузы между попытками.
            return bounded(attempt, deadline).transformDeferred(CircuitBreakerOperator.of(policy.breaker()))
                    .transformDeferred(BulkheadOperator.of(policy.bulkhead()))
                    .doOnError(BulkheadFullException.class, ignored -> {
                        var observer = metrics;
                        if (observer != null) observer.bulkheadRejected(dependency);
                    });
        });
    }

    private long deadline(Duration budget) {
        return System.nanoTime() + budget.minus(settings.reserve()).toNanos();
    }

    private static <T> Mono<T> bounded(Mono<T> work, long deadline) {
        long remaining = deadline - System.nanoTime();
        return remaining <= 0 ? Mono.error(new TimeoutException("Исчерпан бюджет запроса"))
                : work.timeout(Duration.ofNanos(remaining));
    }

    private static boolean clientError(Throwable error) {
        return error instanceof WebClientResponseException http && http.getStatusCode().is4xxClientError()
                || error instanceof ResponseStatusException status && status.getStatusCode().is4xxClientError();
    }

    private static boolean transientFailure(Throwable error) {
        return error instanceof TimeoutException || error instanceof IOException
                || error instanceof org.springframework.web.reactive.function.client.WebClientRequestException
                || error instanceof WebClientResponseException http && http.getStatusCode().is5xxServerError()
                || error instanceof ResponseStatusException status && status.getStatusCode().is5xxServerError();
    }
}
