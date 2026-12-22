package com.github.gluhov.iotplatform.orchestrator.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.List;

@ConfigurationProperties("orchestrator.resilience")
public record ResilienceConfiguration(Duration deadline, Duration reserve, Duration backgroundBudget,
                                      Duration attemptTimeout, int concurrency, int windowSize,
                                      float failureThreshold, Duration openDuration, int maxAttempts,
                                      Duration retryBase, Double jitter) {
    public ResilienceConfiguration {
        for (Duration duration : List.of(deadline, reserve, backgroundBudget, attemptTimeout, openDuration, retryBase)) {
            if (duration.isNegative() || duration.isZero()) throw new IllegalArgumentException("Ожидается положительная длительность");
        }
        if (deadline.compareTo(reserve) <= 0 || backgroundBudget.compareTo(reserve) <= 0 || concurrency < 1
                || windowSize < 1 || !(failureThreshold > 0 && failureThreshold <= 100) || maxAttempts < 1
                || jitter == null || !(jitter > 0 && jitter <= 1)) {
            throw new IllegalArgumentException("Некорректные ограничения исходящих запросов");
        }
    }
}
