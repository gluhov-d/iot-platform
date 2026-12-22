package com.github.gluhov.iotplatform.orchestrator.it;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.AxonOperationStore;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.SagaOwners;
import com.github.gluhov.iotplatform.orchestrator.config.SagaConfiguration;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.Outcome;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.Step;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Проверяет запуск enabled SagaConfiguration на настоящих Axon DCB и PostgreSQL. */
@Testcontainers
@Timeout(120)
class ItSagaConfigurationTest {
    @Container
    static final GenericContainer<?> AXON = new GenericContainer<>("axoniq/axonserver:2026.0.0")
            .withEnv("AXONIQ_AXONSERVER_STANDALONEDCB", "true").withExposedPorts(8124);
    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18.6-alpine")
            .withPassword(UUID.randomUUID().toString());

    @Test
    void givenSagaEnabled_whenUpdateAccepted_thenSchedulerCompletesSagaWithOriginalValues() throws Exception {
        String operationId;
        String deviceId = "it-device-" + UUID.randomUUID();
        String targetVersion = "7.12.3-rc.4";
        var invocations = new CopyOnWriteArrayList<AxonOperationStore.State>();
        SagaOwners owners = mock(SagaOwners.class);
        when(owners.invoke(any(), anyBoolean())).thenAnswer(call -> {
            var state = (AxonOperationStore.State) call.getArgument(0);
            invocations.add(state);
            return state.step() == Step.SET
                    ? new com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.SagaWorker.Reply(Outcome.CONFIRMED, "router-it", "7.11.0", null)
                    : new com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.SagaWorker.Reply(Outcome.CONFIRMED, null, null, "command-it");
        });

        try (var context = new AnnotationConfigApplicationContext()) {
            context.getBeanFactory().setConversionService(new org.springframework.boot.convert.ApplicationConversionService());
            var settings = new java.util.HashMap<String, Object>(Map.of(
                    "saga.enabled", "true",
                    "saga.axon.client-id", "saga-config-it",
                    "saga.axon.component-name", "saga-config-it-" + UUID.randomUUID(),
                    "saga.axon.host", AXON.getHost(),
                    "saga.axon.port", Integer.toString(AXON.getMappedPort(8124)),
                    "saga.axon.context", "default",
                    "saga.axon.timeout", "10s",
                    "saga.postgres.url", POSTGRES.getJdbcUrl(),
                    "saga.postgres.username", POSTGRES.getUsername(),
                    "saga.postgres.password", POSTGRES.getPassword()));
            settings.put("saga.page-size", "10");
            settings.put("orchestrator.resilience.retry-base", "20ms");
            settings.put("saga.scheduler.interval", "25ms");
            settings.put("saga.review.interval", "1s");
            context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("it", settings));
            context.registerBean(ObjectMapper.class, () -> new ObjectMapper());
            context.registerBean(SagaOwners.class, () -> owners);
            var registry = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
            context.registerBean(com.github.gluhov.iotplatform.orchestrator.support.OrchestrationMetrics.class,
                    () -> new com.github.gluhov.iotplatform.orchestrator.support.OrchestrationMetrics(registry));
            context.register(SagaConfiguration.class);
            context.refresh();

            var store = context.getBean(AxonOperationStore.class);
            var factory = context.getBean(io.axoniq.axonserver.connector.AxonServerConnectionFactory.class);
            org.awaitility.Awaitility.await().atMost(45, TimeUnit.SECONDS).ignoreExceptions()
                    .until(() -> factory.connect("default").dcbEventChannel().head().get(5, TimeUnit.SECONDS) != null);
            operationId = store.accept("it-issuer", "it-subject", UUID.randomUUID().toString(), deviceId,
                    targetVersion, null, Instant.now().plusSeconds(60)).toString();

            org.awaitility.Awaitility.await().atMost(30, TimeUnit.SECONDS)
                    .pollInterval(Duration.ofMillis(50))
                    .untilAsserted(() -> assertThat(store.state(UUID.fromString(operationId)).status()).isEqualTo("SUCCEEDED"));

            var accepted = store.accepted(UUID.fromString(operationId)).orElseThrow();
            assertThat(accepted.operationId().toString()).isEqualTo(operationId);
            assertThat(accepted.targetVersion()).isEqualTo(targetVersion);
            assertThat(invocations).extracting(AxonOperationStore.State::step).containsExactly(Step.SET, Step.CREATE, Step.EVENT);
            assertThat(invocations).allSatisfy(state -> {
                assertThat(state.accepted().operationId().toString()).isEqualTo(operationId);
                assertThat(state.accepted().targetVersion()).isEqualTo(targetVersion);
            });
            assertThat(context.getBean("sagaScheduler")).isNotNull();
            org.awaitility.Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(registry.get("orchestration.saga.transitions").tags("status", "SUCCEEDED", "step", "EVENT")
                            .counter().count()).isEqualTo(1));
        }
    }
}
