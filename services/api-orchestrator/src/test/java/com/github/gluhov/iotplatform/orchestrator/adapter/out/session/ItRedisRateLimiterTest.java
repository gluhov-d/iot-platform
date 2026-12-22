package com.github.gluhov.iotplatform.orchestrator.adapter.out.session;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.serializer.RedisSerializationContext;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ItRedisRateLimiterTest {
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:8.6.7-alpine")).withExposedPorts(6379);
    LettuceConnectionFactory factory;
    ReactiveStringRedisTemplate redis;
    RedisRateLimiter limiter;

    @BeforeAll static void start() { REDIS.start(); }

    @BeforeEach void setUp() {
        factory = new LettuceConnectionFactory(REDIS.getHost(), REDIS.getMappedPort(6379));
        factory.afterPropertiesSet();
        factory.start();
        redis = new ReactiveStringRedisTemplate(factory, RedisSerializationContext.string());
        limiter = new RedisRateLimiter(redis, Duration.ofSeconds(30), Duration.ofSeconds(2), 2, 2, 2);
    }

    @AfterEach void close() {
        if (factory.isRunning()) factory.destroy();
    }

    @AfterAll static void stop() { REDIS.stop(); }

    @Test void givenDifferentIpsAndAccounts_whenLogin_thenApplyIndependentLimits() {
        StepVerifier.create(limiter.login("192.0.2.1", "  Alice ")).expectNext(0L).verifyComplete();
        StepVerifier.create(limiter.login("192.0.2.1", "ALICE")).expectNext(0L).verifyComplete();
        StepVerifier.create(limiter.login("192.0.2.1", "alice")).assertNext(value -> assertThat(value).isPositive()).verifyComplete();
        StepVerifier.create(limiter.login("192.0.2.2", "alice")).assertNext(value -> assertThat(value).isPositive()).verifyComplete();
        StepVerifier.create(limiter.login("192.0.2.2", "bob")).expectNext(0L).verifyComplete();
        StepVerifier.create(limiter.login("192.0.2.1", "carol")).assertNext(value -> assertThat(value).isPositive()).verifyComplete();
    }

    @Test void givenConcurrentStarts_whenSharingSubject_thenOnlyTwoPass() {
        List<Long> results = Flux.range(0, 20)
                .flatMap(i -> limiter.start("subject-" + i), 20)
                .collectList().block();
        assertThat(results).hasSize(20).containsOnly(0L);
        List<Long> sameSubject = Flux.range(0, 20).flatMap(i -> limiter.start("shared"), 20).collectList().block();
        assertThat(sameSubject.stream().filter(value -> value == 0L)).hasSize(2);
        assertThat(sameSubject.stream().filter(value -> value > 0L)).hasSize(18);
        StepVerifier.create(redis.keys("api-orchestrator:rate-limit:start:*").collectList())
                .assertNext(keys -> assertThat(keys).isNotEmpty().allMatch(key -> key.matches("api-orchestrator:rate-limit:start:[a-f0-9]{64}")))
                .verifyComplete();
    }

    @Test void givenExpiredWindow_whenStartingAgain_thenAllowRequest() {
        var shortWindow = new RedisRateLimiter(redis, Duration.ofMillis(500), Duration.ofSeconds(2), 1, 1, 1);
        StepVerifier.create(shortWindow.start("ttl").then(shortWindow.start("ttl"))).expectNext(1L).verifyComplete();
        StepVerifier.create(shortWindow.start("ttl").delaySubscription(Duration.ofMillis(600))).expectNext(0L).verifyComplete();
    }

    @Test void givenUnavailableRedis_whenStart_thenFailClosed() {
        factory.destroy();
        StepVerifier.create(limiter.start("unavailable"))
                .expectError()
                .verify(Duration.ofSeconds(5));
    }
}
