package com.github.gluhov.iotplatform.orchestrator.config;

import com.github.gluhov.iotplatform.orchestrator.support.OrchestrationMetrics;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.AxonOperationStore;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.SagaCursor;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.SagaOwners;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.SagaProcessor;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.SagaWorker;
import io.axoniq.axonserver.connector.AxonServerConnectionFactory;
import io.axoniq.axonserver.connector.impl.ServerAddress;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.ObjectMapper;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "saga.enabled", havingValue = "true")
public class SagaConfiguration {
    @Bean(destroyMethod = "shutdown")
    AxonServerConnectionFactory sagaAxonConnectionFactory(
            @Value("${saga.axon.client-id}") String clientId,
            @Value("${saga.axon.component-name}") String componentName,
            @Value("${saga.axon.host}") String host,
            @Value("${saga.axon.port}") int port) {
        return AxonServerConnectionFactory.forClient(clientId, componentName)
                .routingServers(new ServerAddress(host, port)).build();
    }

    @Bean
    AxonOperationStore axonOperationStore(AxonServerConnectionFactory factory, ObjectMapper mapper,
                                           @Value("${saga.axon.context}") String context,
                                           @Value("${saga.axon.timeout}") Duration timeout,
                                           @Value("${orchestrator.resilience.retry-base}") Duration retryDelay) {
        return new AxonOperationStore(factory.connect(context).dcbEventChannel(), mapper, timeout, retryDelay);
    }

    @Bean
    DataSource sagaDataSource(@Value("${saga.postgres.url}") String url,
                              @Value("${saga.postgres.username}") String username,
                              @Value("${saga.postgres.password}") String password) {
        var source = new org.postgresql.ds.PGSimpleDataSource();
        source.setURL(url);
        source.setUser(username);
        source.setPassword(password);
        return source;
    }

    @Bean
    SagaCursor sagaCursor(DataSource sagaDataSource) {
        return new SagaCursor(sagaDataSource);
    }

    @Bean
    SagaWorker sagaWorker(AxonOperationStore store, SagaOwners owners, OrchestrationMetrics metrics) {
        return new SagaWorker(store, owners, metrics);
    }

    @Bean
    SagaProcessor sagaProcessor(AxonOperationStore store, SagaCursor cursor, SagaWorker worker,
                                @Value("${saga.page-size}") int pageSize) {
        return new SagaProcessor(store, cursor, worker, pageSize);
    }

    @Bean(destroyMethod = "shutdownNow")
    ScheduledExecutorService sagaScheduler(SagaProcessor processor,
                                           AxonOperationStore store, OrchestrationMetrics metrics,
                                           @Value("${saga.review.interval}") Duration reviewInterval,
                                           @Value("${saga.scheduler.interval}") Duration interval) {
        var scheduler = new ScheduledThreadPoolExecutor(2, task -> {
            var thread = new Thread(task, "saga-processor");
            thread.setDaemon(false);
            return thread;
        });
        scheduler.setRemoveOnCancelPolicy(true);
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                metrics.pendingManualReview(store.manualReviews());
            } catch (RuntimeException unavailable) {
                // При недоступности журнала сохраняем последнее подтверждённое значение.
            }
        }, 0, reviewInterval.toMillis(), TimeUnit.MILLISECONDS);
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                processor.tick();
            } catch (Throwable ignored) {
                // Не выводим исключение: его цепочка может содержать конфигурационные секреты.
            }
        }, 0, interval.toMillis(), TimeUnit.MILLISECONDS);
        return scheduler;
    }
}
