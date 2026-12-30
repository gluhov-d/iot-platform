package com.github.gluhov.iotplatform.orchestrator.adapter.out.axon;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.grpc.RouterSagaClient;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.http.HttpSagaClient;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.Outcome;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.Step;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/** Синхронный мост Axon worker к асинхронным владельцам; вызывается только на выделенном worker-потоке. */
@Component
@ConditionalOnProperty(name = "saga.enabled", havingValue = "true")
public final class SagaOwners implements SagaWorker.Owner {
    private final HttpSagaClient http;
    private final RouterSagaClient router;

    public SagaOwners(HttpSagaClient http, RouterSagaClient router) {
        this.http = http;
        this.router = router;
    }

    @Override
    public SagaWorker.Reply invoke(AxonOperationStore.State state, boolean lookup) {
        try {
            return switch (state.step()) {
                case SET -> from(http.change(state.accepted().operationId(), state.accepted().deviceId(),
                        stepId(state, "agent-set"), state.accepted().targetVersion(), state.accepted().traceparent(), lookup).block());
                case CREATE -> from(router.create(state.accepted().operationId(), state.routerId(),
                        state.accepted().targetVersion(), state.accepted().traceparent(), lookup).block());
                case EVENT -> from(http.event(state.accepted().operationId(), state.accepted().deviceId(),
                        state.accepted().targetVersion(), state.commandId(), state.timestampMs(),
                        state.accepted().traceparent(), lookup).block());
                case CANCEL -> from(router.cancel(state.commandId(), state.accepted().traceparent(), lookup).block());
                case RESTORE -> from(http.change(state.accepted().operationId(), state.accepted().deviceId(),
                        stepId(state, "agent-restore"), null, state.accepted().traceparent(), lookup).block());
            };
        } catch (RuntimeException failure) {
            // Отказ до отправки на SEND (breaker, bulkhead, служебный токен) — доказанный отказ шага,
            // а не неизвестный исход. Неудачная сверка (LOOKUP) не доказывает отказ уже принятой операции.
            if (!lookup && com.github.gluhov.iotplatform.orchestrator.config.OutboundPolicy.notSent(failure)
                    && state.step() != Step.CANCEL && state.step() != Step.RESTORE) {
                return new SagaWorker.Reply(Outcome.REJECTED, null, null, state.commandId());
            }
            // Сбой транспорта/клиента после отправки не является доказательством отказа операции владельца.
            return new SagaWorker.Reply(Outcome.UNKNOWN, null, null, state.commandId());
        }
    }

    private static String stepId(AxonOperationStore.State state, String suffix) {
        return state.accepted().operationId() + ":" + suffix;
    }

    private static SagaWorker.Reply from(HttpSagaClient.Result result) {
        return result == null ? unknown(null) : new SagaWorker.Reply(result.outcome(), result.routerId(), result.oldVersion(), null);
    }

    private static SagaWorker.Reply from(RouterSagaClient.Result result) {
        return result == null ? unknown(null) : new SagaWorker.Reply(result.outcome(), null, null, result.commandId());
    }

    private static SagaWorker.Reply unknown(String commandId) {
        return new SagaWorker.Reply(Outcome.UNKNOWN, null, null, commandId);
    }
}
