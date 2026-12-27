package com.github.gluhov.iotplatform.orchestrator.adapter.out.http;

import com.github.gluhov.iotplatform.deviceservice.api.DevicesApi;
import com.github.gluhov.iotplatform.deviceservice.api.model.AgentVersionChangeRequest;
import com.github.gluhov.iotplatform.deviceservice.api.model.AgentVersionChangeResult;
import com.github.gluhov.iotplatform.eventservice.api.EventsApi;
import com.github.gluhov.iotplatform.eventservice.api.model.Event;
import com.github.gluhov.iotplatform.eventservice.api.model.EventPublishRequest;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.auth.ServiceTokenClient;
import com.github.gluhov.iotplatform.orchestrator.config.OutboundPolicy;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatusCode;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import org.springframework.web.reactive.function.client.support.WebClientAdapter;
import org.springframework.web.service.invoker.HttpServiceProxyFactory;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

@Component
public final class HttpSagaClient {
    public record Result(AgentUpdateSaga.Outcome outcome, String routerId, String oldVersion) {}

    private final WebClient.Builder webClientBuilder;
    private final ServiceTokenClient serviceTokens;
    private final OutboundPolicy outboundPolicy;
    private final String deviceUrl;
    private final String eventUrl;

    public HttpSagaClient(WebClient.Builder webClientBuilder, ServiceTokenClient serviceTokens,
                          OutboundPolicy outboundPolicy,
                          @Value("${downstream.device-url}") String deviceUrl,
                          @Value("${downstream.event-url}") String eventUrl) {
        this.webClientBuilder = webClientBuilder;
        this.serviceTokens = serviceTokens;
        this.outboundPolicy = outboundPolicy;
        this.deviceUrl = deviceUrl;
        this.eventUrl = eventUrl;
    }

    public Mono<Result> change(UUID operationId, String deviceId, String stepId, String targetVersion,
                               String traceparent, boolean lookup) {
        return token("device-service").flatMap(token -> outboundPolicy.call("device-service", lookup, () ->
                Mono.fromCallable(() -> {
                    DevicesApi api = devices(token, traceparent);
                    if (lookup) {
                        try {
                            AgentVersionChangeResult body = api.getAgentVersionChange(deviceId, stepId).getBody();
                            if (body == null || !deviceId.equals(body.getDeviceId()) || !stepId.equals(body.getStepId())
                                    || !operationId.toString().equals(body.getOperationId())) return result(AgentUpdateSaga.Outcome.CONFLICT, null, null);
                            if (body.getResult() == AgentVersionChangeResult.ResultEnum.APPLIED && body.getRouterId() == null)
                                return result(AgentUpdateSaga.Outcome.CONFLICT, null, null);
                            return switch (body.getResult()) {
                                case APPLIED -> result(AgentUpdateSaga.Outcome.CONFIRMED, body.getRouterId(), body.getOldVersion());
                                case REJECTED -> result(AgentUpdateSaga.Outcome.REJECTED, body.getRouterId(), body.getOldVersion());
                                default -> result(AgentUpdateSaga.Outcome.CONFLICT, null, null);
                            };
                        } catch (WebClientResponseException error) {
                            if (error.getStatusCode().is5xxServerError()) throw error;
                            return fromHttp(error, null, null, true);
                        }
                    }
                    AgentVersionChangeRequest request = new AgentVersionChangeRequest();
                    request.setOperationId(operationId.toString());
                    request.setStepId(stepId);
                    request.setAction(targetVersion == null ? AgentVersionChangeRequest.ActionEnum.RESTORE : AgentVersionChangeRequest.ActionEnum.SET);
                    if (targetVersion != null) request.setTargetVersion(targetVersion);
                    try {
                        api.requestAgentVersionChange(deviceId, request);
                        return result(AgentUpdateSaga.Outcome.UNKNOWN, null, null);
                    } catch (WebClientResponseException error) {
                        // 5xx должен пройти через circuit breaker; исход классифицируется снаружи policy.call.
                        if (error.getStatusCode().is5xxServerError()) throw error;
                        return fromHttp(error, null, null, false);
                    }
                }).subscribeOn(Schedulers.boundedElastic())))
                .onErrorResume(error -> failure(error, lookup));
    }

    public Mono<Result> event(UUID operationId, String deviceId, String version, String commandId,
                              long timestampMs, String traceparent, boolean lookup) {
        return token("event-service").flatMap(token -> outboundPolicy.call("event-service", lookup, () ->
                Mono.fromCallable(() -> {
                    EventsApi api = events(token, traceparent);
                    if (lookup) {
                        try {
                            Event body = api.getEventById(operationId.toString()).getBody();
                            if (body == null || !operationId.toString().equals(body.getEventId())
                                    || !deviceId.equals(body.getDeviceId()) || body.getTimestampMs() == null
                                    || body.getTimestampMs() != timestampMs || !"AGENT_UPDATE_ACCEPTED".equals(body.getEventType())
                                    || !"api-orchestrator".equals(body.getSourceSystem()) || !samePayload(body.getPayload(), operationId, commandId, version))
                                return result(AgentUpdateSaga.Outcome.CONFLICT, null, null);
                            return result(AgentUpdateSaga.Outcome.CONFIRMED, null, null);
                        } catch (WebClientResponseException error) {
                            return fromHttp(error, null, null, true);
                        }
                    }
                    EventPublishRequest request = new EventPublishRequest();
                    request.setEventId(operationId.toString());
                    request.setDeviceId(deviceId);
                    request.setTimestampMs(timestampMs);
                    request.setEventType("AGENT_UPDATE_ACCEPTED");
                    request.setPayload(Map.of("operationId", operationId.toString(), "commandId", commandId, "version", version));
                    try {
                        var response = api.publishEvent(request);
                        return response != null && response.getStatusCode().value() == 202
                                && response.getBody() != null
                                && operationId.toString().equals(response.getBody().getEventId())
                                ? result(AgentUpdateSaga.Outcome.CONFIRMED, null, null)
                                : result(AgentUpdateSaga.Outcome.UNKNOWN, null, null);
                    } catch (WebClientResponseException error) {
                        if (error.getStatusCode().is5xxServerError()) throw error;
                        return fromHttp(error, null, null, false);
                    }
                }).subscribeOn(Schedulers.boundedElastic())))
                .onErrorResume(error -> failure(error, lookup));
    }

    private static Mono<Result> failure(Throwable error, boolean lookup) {
        // На сверке отказ политики или токена до вызова оставляет исход неизвестным, а не доказанным отказом.
        if (lookup && OutboundPolicy.notSent(error))
            return Mono.just(result(AgentUpdateSaga.Outcome.UNKNOWN, null, null));
        if (error instanceof WebClientResponseException http)
            return lookup ? Mono.error(http) : Mono.just(fromHttp(http, null, null, false));
        return Mono.error(error);
    }

    private static boolean samePayload(Map<String, Object> payload, UUID operationId, String commandId, String version) {
        return payload != null && payload.equals(Map.of("operationId", operationId.toString(),
                "commandId", commandId, "version", version));
    }

    private static Result fromHttp(WebClientResponseException error, String routerId, String oldVersion, boolean read) {
        HttpStatusCode status = error.getStatusCode();
        if (status.value() == 404) return result(AgentUpdateSaga.Outcome.UNKNOWN, routerId, oldVersion);
        if (status.value() == 409) return result(AgentUpdateSaga.Outcome.CONFLICT, routerId, oldVersion);
        if (read) {
            if (status.is5xxServerError()) throw error;
            return result(AgentUpdateSaga.Outcome.UNKNOWN, routerId, oldVersion);
        }
        String body = error.getResponseBodyAsString();
        if (status.value() == 503 && body.contains("\"code\":\"COMMAND_NOT_ACCEPTED\""))
            return result(AgentUpdateSaga.Outcome.REJECTED, routerId, oldVersion);
        if (status.value() == 503 && body.contains("\"code\":\"KAFKA_PUBLISH_FAILED\""))
            return result(AgentUpdateSaga.Outcome.REJECTED, routerId, oldVersion);
        return result(AgentUpdateSaga.Outcome.UNKNOWN, routerId, oldVersion);
    }

    private static Result result(AgentUpdateSaga.Outcome outcome, String routerId, String oldVersion) {
        return new Result(outcome, routerId, oldVersion);
    }

    private Mono<String> token(String target) {
        // Токен получается до повтора и breaker целевого сервиса: ошибка Keycloak не является сбоем цели.
        return serviceTokens.token(target)
                .onErrorMap(error -> new OutboundPolicy.NotSentException("Не получен служебный токен " + target, error));
    }

    private DevicesApi devices(String token, String traceparent) {
        return HttpServiceProxyFactory.builderFor(WebClientAdapter.create(client(deviceUrl, token, traceparent))).build().createClient(DevicesApi.class);
    }

    private EventsApi events(String token, String traceparent) {
        return HttpServiceProxyFactory.builderFor(WebClientAdapter.create(client(eventUrl, token, traceparent))).build().createClient(EventsApi.class);
    }

    private WebClient client(String baseUrl, String token, String traceparent) {
        WebClient.Builder builder = webClientBuilder.clone().baseUrl(baseUrl)
                .defaultHeader(HttpHeaders.AUTHORIZATION, "Bearer " + token);
        // Фоновый поток уже не содержит контекст входящего HTTP-запроса. Возвращаем родителя из Axon
        // после фильтров клиента: иначе автоинструментация подменяет его новым корневым traceId.
        if (traceparent != null && !traceparent.isBlank()) {
            builder.filter((request, next) -> next.exchange(org.springframework.web.reactive.function.client.ClientRequest
                    .from(request).headers(headers -> headers.set("traceparent", traceparent)).build()));
        }
        return builder.build();
    }
}
