package com.github.gluhov.iotplatform.orchestrator.adapter.in.http;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.http.RegistryClients;
import com.github.gluhov.iotplatform.orchestrator.api.DevicesApi;
import com.github.gluhov.iotplatform.orchestrator.api.model.Device;
import com.github.gluhov.iotplatform.orchestrator.api.model.DeviceWithEvents;
import com.github.gluhov.iotplatform.orchestrator.api.model.PublicEvent;
import com.github.gluhov.iotplatform.orchestrator.domain.service.ReadDeviceWithEvents;
import com.github.gluhov.iotplatform.orchestrator.domain.service.ReadDeviceWithEvents.*;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.reactive.function.client.WebClientRequestException;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.time.OffsetDateTime;
import java.util.Objects;
import java.util.concurrent.TimeoutException;

@RestController
class DeviceController implements DevicesApi {
    private static final java.util.regex.Pattern DEVICE_ID = java.util.regex.Pattern.compile("^[^/\\s]+$");
    private final ReadDeviceWithEvents read;

    DeviceController(RegistryClients clients) {
        read = new ReadDeviceWithEvents(id -> clients.device(id)
                .onErrorMap(WebClientResponseException.NotFound.class, error -> new ResponseStatusException(HttpStatus.NOT_FOUND))
                .map(d -> new Card(d.getDeviceId(), Objects.requireNonNull(d.getTenantId()), Objects.requireNonNull(d.getDeviceType()),
                        d.getStatus().toString(), d.getName(), d.getFirmwareVersion(), d.getOsName(), d.getOsVersion())),
                query -> clients.events(query.deviceId(), query.from(), query.to(), query.limit(), query.cursor())
                        .onErrorMap(DeviceController::unavailable, error -> new UnavailableHistory())
                        .onErrorMap(WebClientResponseException.BadRequest.class, error -> new InvalidQuery())
                        .map(page -> new Page(page.getItems().stream().map(event -> {
                            if (!query.deviceId().equals(event.getDeviceId())) throw new IllegalStateException("Чужое событие");
                            return new Item(Objects.requireNonNull(event.getEventId()), event.getTimestampMs(),
                                    Objects.requireNonNull(event.getEventType()));
                        }).toList(), page.getNextCursor())));
    }

    private static boolean unavailable(Throwable error) {
        return error instanceof WebClientRequestException || error instanceof TimeoutException
                || error instanceof BulkheadFullException || error instanceof CallNotPermittedException
                || error instanceof com.github.gluhov.iotplatform.orchestrator.config.OutboundPolicy.NotSentException
                || error instanceof WebClientResponseException response && (response.getStatusCode().is5xxServerError()
                        || response.getStatusCode().value() == 429);
    }

    private static String checkDeviceId(String raw) {
        String deviceId = decodePath(raw);
        if (deviceId == null || deviceId.isEmpty() || deviceId.length() > 128 || !DEVICE_ID.matcher(deviceId).matches()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "VALIDATION_FAILED");
        }
        return deviceId;
    }

    static String decodePath(String value) {
        if (value == null) return null;
        try {
            return org.springframework.web.util.UriUtils.decode(value, java.nio.charset.StandardCharsets.UTF_8);
        } catch (IllegalArgumentException invalid) {
            return value;
        }
    }

    private static Device device(Card card) {
        return new Device(card.id(), card.tenant(), card.type(), card.status()).name(card.name())
                .firmwareVersion(card.firmware()).osName(card.os()).osVersion(card.osVersion());
    }

    @Override public Mono<ResponseEntity<Device>> getDevice(String id, ServerWebExchange exchange) {
        String deviceId = checkDeviceId(id);
        return read.device(deviceId).map(card -> ResponseEntity.ok(device(card)));
    }

    @Override public Mono<ResponseEntity<DeviceWithEvents>> getDeviceWithEvents(String id, OffsetDateTime from,
            OffsetDateTime to, Integer limit, String cursor, ServerWebExchange exchange) {
        String deviceId = checkDeviceId(id);
        return read.execute(new Query(deviceId, from, to, limit, cursor))
                .onErrorMap(InvalidQuery.class, error -> new ResponseStatusException(HttpStatus.BAD_REQUEST, "EVENT_QUERY_INVALID"))
                .map(result -> {
                    var page = result.history();
                    var status = page == null ? DeviceWithEvents.EventsStatusEnum.UNAVAILABLE : DeviceWithEvents.EventsStatusEnum.AVAILABLE;
                    var events = page == null ? null : page.items().stream()
                            .map(item -> new PublicEvent(item.id(), item.timestamp(), item.type())).toList();
                    return ResponseEntity.ok(new DeviceWithEvents(device(result.card()), status, events)
                            .nextCursor(page == null ? null : page.cursor()));
                });
    }
}
