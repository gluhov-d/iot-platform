package com.github.gluhov.iotplatform.orchestrator.adapter.in.http;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.AxonOperationStore;
import com.github.gluhov.iotplatform.orchestrator.api.AgentUpdatesApi;
import com.github.gluhov.iotplatform.orchestrator.api.model.AgentUpdateAccepted;
import com.github.gluhov.iotplatform.orchestrator.api.model.AgentUpdateRequest;
import com.github.gluhov.iotplatform.orchestrator.api.model.AgentUpdateStatus;
import io.micrometer.tracing.handler.TracingObservationHandler.TracingContext;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.server.reactive.observation.ServerRequestObservationContext;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.concurrent.TimeoutException;

@RestController
@ConditionalOnProperty(name = "saga.enabled", havingValue = "true")
public class AgentUpdatesController implements AgentUpdatesApi {
    private static final java.util.regex.Pattern DEVICE_ID = java.util.regex.Pattern.compile("^[^/\\s]+$");
    private static final java.util.regex.Pattern TARGET_VERSION = java.util.regex.Pattern.compile("^[0-9A-Za-z.+-]{1,32}$");
    private final AxonOperationStore store;
    private final Duration deadline;

    private final String issuer;

    public AgentUpdatesController(AxonOperationStore store, @Value("${saga.deadline}") Duration deadline,
                                  @Value("${session.issuer}") String issuer) {
        this.issuer = issuer;
        this.store = store;
        this.deadline = deadline;
    }

    @Override
    public Mono<ResponseEntity<AgentUpdateAccepted>> startAgentUpdate(String deviceId, java.net.URI origin,
            String csrf, String idempotencyKey, Mono<AgentUpdateRequest> agentUpdateRequest,
            String traceparent, ServerWebExchange exchange) {
        var session = exchange.<com.github.gluhov.iotplatform.orchestrator.domain.model.BrowserSession>
                getRequiredAttribute(SessionController.SESSION);
        String checkedDeviceId = DeviceController.decodePath(deviceId);
        if (checkedDeviceId == null || checkedDeviceId.isEmpty() || checkedDeviceId.length() > 128
                || !DEVICE_ID.matcher(checkedDeviceId).matches()) {
            return Mono.error(new ResponseStatusException(HttpStatus.BAD_REQUEST, "VALIDATION_FAILED"));
        }
        return agentUpdateRequest.flatMap(request -> {
            if (request.getTargetVersion() == null || !TARGET_VERSION.matcher(request.getTargetVersion()).matches()) {
                return Mono.error(new ResponseStatusException(HttpStatus.BAD_REQUEST, "VALIDATION_FAILED"));
            }
            return Mono.fromCallable(() -> {
            String activeTraceparent = activeTraceparent(exchange);
            UUID id = store.accept(issuer, session.subject(), idempotencyKey, checkedDeviceId,
                    request.getTargetVersion(), activeTraceparent, Instant.now().plus(deadline));
            return ResponseEntity.accepted().location(exchange.getRequest().getURI().resolve(
                            "/api/v1/agent-updates/" + id))
                    .body(new AgentUpdateAccepted(id, checkedDeviceId, AgentUpdateAccepted.StatusEnum.ACCEPTED,
                            java.time.OffsetDateTime.now(java.time.ZoneOffset.UTC)));
            }).subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic());
        }).onErrorMap(error -> {
            if (error instanceof AxonOperationStore.Conflict conflict) return new ResponseStatusException(HttpStatus.CONFLICT, conflict.getMessage());
            if (error instanceof TimeoutException || error instanceof IllegalStateException) return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
            return error;
        });
    }

    @Override
    public Mono<ResponseEntity<AgentUpdateStatus>> getAgentUpdate(UUID operationId, ServerWebExchange exchange) {
        var session = exchange.<com.github.gluhov.iotplatform.orchestrator.domain.model.BrowserSession>
                getRequiredAttribute(SessionController.SESSION);
        return Mono.fromCallable(() -> store.state(operationId)).subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
                .flatMap(state -> issuer.equals(state.accepted().issuer()) && session.subject().equals(state.accepted().subject())
                        ? Mono.just(ResponseEntity.ok(new AgentUpdateStatus(operationId, publicStatus(state.status())).reasonCode(state.reason())))
                        : Mono.error(new ResponseStatusException(HttpStatus.NOT_FOUND)))
                .onErrorMap(NoSuchElementException.class, error -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    private static AgentUpdateStatus.StatusEnum publicStatus(String status) {
        return switch (status) {
            case "SET_PENDING", "CREATE_PENDING", "EVENT_PENDING" -> AgentUpdateStatus.StatusEnum.RUNNING;
            case "CANCEL_PENDING", "RESTORE_PENDING" -> AgentUpdateStatus.StatusEnum.COMPENSATING;
            default -> AgentUpdateStatus.StatusEnum.valueOf(status);
        };
    }

    private static String activeTraceparent(ServerWebExchange exchange) {
        return ServerRequestObservationContext.findCurrent(exchange.getAttributes())
                .map(context -> context.<TracingContext>get(TracingContext.class))
                .map(TracingContext::getSpan)
                .map(span -> String.format("00-%s-%s-%s", span.context().traceId(), span.context().spanId(),
                        Boolean.TRUE.equals(span.context().sampled()) ? "01" : "00"))
                .orElse(null);
    }
}
