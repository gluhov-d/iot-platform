package com.github.gluhov.iotplatform.orchestrator.adapter.out.session;

import org.junit.jupiter.api.*;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.serializer.RedisSerializationContext;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;
import reactor.test.StepVerifier;
import java.time.Duration;
import static org.assertj.core.api.Assertions.assertThat;

class ItRedisSessionTest {
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:8.6.7-alpine")).withExposedPorts(6379);
    LettuceConnectionFactory factory;
    ReactiveStringRedisTemplate redis;
    RedisSessionAdapter adapter;
    final byte[] key = "0123456789abcdef0123456789abcdef".getBytes();
    @BeforeAll static void start() { REDIS.start(); }
    @BeforeEach void setUp() {
        factory = new LettuceConnectionFactory(REDIS.getHost(), REDIS.getMappedPort(6379)); factory.afterPropertiesSet(); factory.start();
        redis = new ReactiveStringRedisTemplate(factory, RedisSerializationContext.string());
        adapter = new RedisSessionAdapter(redis, key, Duration.ofMinutes(5));
    }
    @AfterEach void close() { redis.getConnectionFactory().getReactiveConnection().serverCommands().flushDb().block(); factory.destroy(); }
    @AfterAll static void stop() { REDIS.stop(); }
    @Test void lifecycleAndAtomicOperations() {
        StepVerifier.create(adapter.create("s", "secret", Duration.ofSeconds(20))).expectNext(true).verifyComplete();
        StepVerifier.create(redis.opsForValue().get("s")).assertNext(v -> assertThat(v).isNotEqualTo("secret")).verifyComplete();
        StepVerifier.create(adapter.read("s")).expectNext("secret").verifyComplete();
        StepVerifier.create(adapter.replace("s", "wrong", "x", Duration.ofSeconds(10))).expectNext(false).verifyComplete();
        StepVerifier.create(adapter.replace("s", "secret", "next", Duration.ofSeconds(10))).expectNext(true).verifyComplete();
        StepVerifier.create(adapter.read("s")).expectNext("next").verifyComplete();
        StepVerifier.create(adapter.revoke("s")).expectNext("next").verifyComplete();
        StepVerifier.create(adapter.read("s")).verifyComplete();
        StepVerifier.create(adapter.acquire("lease", "a", Duration.ofSeconds(5))).expectNext(true).verifyComplete();
        StepVerifier.create(adapter.acquire("lease", "b", Duration.ofSeconds(5))).expectNext(false).verifyComplete();
        StepVerifier.create(adapter.release("lease", "b")).verifyComplete();
        StepVerifier.create(adapter.read("lease")).expectNext("a").verifyComplete();
        StepVerifier.create(adapter.release("lease", "a")).verifyComplete();
    }
}
