package com.github.gluhov.iotplatform.orchestrator.it;

import com.github.gluhov.iotplatform.orchestrator.config.OutboundPolicy;
import com.github.gluhov.iotplatform.orchestrator.config.ResilienceConfiguration;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ItResilienceTest {
    private final OutboundPolicy policy = new OutboundPolicy(new ResilienceConfiguration(
            Duration.ofMillis(300), Duration.ofMillis(30), Duration.ofSeconds(2), Duration.ofMillis(100),
            1, 2, 50, Duration.ofSeconds(10), 3, Duration.ofMillis(10), 0.3));

    @ParameterizedTest
    @ValueSource(strings = {"keycloak", "device-service", "event-service", "router-manager"})
    void givenSaturatedDependency_whenCallingOthers_thenOnlyBusyOneRejects(String busy) {
        var held = policy.call(busy, false, Mono::never).subscribe();
        try {
            StepVerifier.create(policy.call(busy, true, () -> Mono.just("second")))
                    .expectError(BulkheadFullException.class).verify(Duration.ofSeconds(1));
            String other = busy.equals("keycloak") ? "device-service" : "keycloak";
            StepVerifier.create(policy.call(other, false, () -> Mono.just("independent")))
                    .expectNext("independent").verifyComplete();
        } finally {
            held.dispose();
        }
        StepVerifier.create(policy.call(busy, false, () -> Mono.just("released"))).expectNext("released").verifyComplete();
    }

    @Test
    void givenFailingWrite_whenBreakerOpens_thenNeverRetryOrCallAgain() {
        var attempts = new AtomicInteger();
        var write = policy.call("router-manager", false, () -> {
            attempts.incrementAndGet();
            return Mono.error(new ResponseStatusException(HttpStatus.BAD_GATEWAY));
        });
        for (int i = 0; i < 2; i++) StepVerifier.create(write).expectError(ResponseStatusException.class).verify();
        StepVerifier.create(write).expectError(CallNotPermittedException.class).verify();
        assertEquals(2, attempts.get());
    }

    @Test
    void givenClientError_whenReading_thenNoRetryAndBreakerStaysClosed() {
        var attempts = new AtomicInteger();
        for (int i = 0; i < 3; i++) {
            StepVerifier.create(policy.call("device-service", true, () -> {
                attempts.incrementAndGet();
                return Mono.error(new ResponseStatusException(HttpStatus.NOT_FOUND));
            })).expectError(ResponseStatusException.class).verify();
        }
        assertEquals(3, attempts.get());
    }

    @Test
    void givenTimeout_whenReading_thenRetryInsideBackgroundBudget() {
        var attempts = new AtomicInteger();
        StepVerifier.create(policy.call("event-service", true, () -> attempts.incrementAndGet() < 3
                ? Mono.never() : Mono.just("ok"))).expectNext("ok").expectComplete().verify(Duration.ofSeconds(3));
        assertEquals(3, attempts.get());
    }

    @Test
    void givenHangingEvents_whenCompositeRead_thenChildEndsBeforeOuterDeadlineAndPartialSucceeds() {
        var strict = new OutboundPolicy(new ResilienceConfiguration(
                Duration.ofMillis(300), Duration.ofMillis(100), Duration.ofSeconds(2), Duration.ofSeconds(5),
                4, 2, 50, Duration.ofSeconds(10), 1, Duration.ofMillis(10), 0.3));
        long started = System.nanoTime();
        String result = strict.request(strict.call("device-service", true, () -> Mono.just("card"))
                        .flatMap(card -> strict.call("event-service", true, () -> Mono.<String>never())
                                .map(page -> card + "+events")
                                .onErrorResume(TimeoutException.class, ignored -> Mono.just(card + "+partial"))))
                .block(Duration.ofSeconds(2));
        long elapsedMs = (System.nanoTime() - started) / 1_000_000;
        assertEquals("card+partial", result);
        org.junit.jupiter.api.Assertions.assertTrue(elapsedMs < 180, "частичный ответ должен успеть до внешнего дедлайна: " + elapsedMs + " мс");
    }

    @Test
    void givenHangingCard_whenCompositeRead_thenOuterDeadlineFails() {
        var strict = new OutboundPolicy(new ResilienceConfiguration(
                Duration.ofMillis(300), Duration.ofMillis(100), Duration.ofSeconds(2), Duration.ofSeconds(5),
                4, 2, 50, Duration.ofSeconds(10), 1, Duration.ofMillis(10), 0.3));
        StepVerifier.create(strict.request(strict.call("device-service", true, () -> Mono.<String>never())))
                .expectError(TimeoutException.class).verify(Duration.ofSeconds(2));
    }

    @Test
    void givenTimeSpentOnAuthentication_whenReading_thenDoNotRenewBudget() {
        var attempts = new AtomicInteger();
        StepVerifier.create(policy.request(Mono.delay(Duration.ofMillis(210)).then(policy.call("device-service", true, () -> {
            attempts.incrementAndGet();
            return Mono.never();
        })))).expectError(TimeoutException.class).verify(Duration.ofSeconds(1));
        assertEquals(1, attempts.get());
    }
}
