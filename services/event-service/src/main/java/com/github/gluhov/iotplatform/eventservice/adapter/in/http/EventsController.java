package com.github.gluhov.iotplatform.eventservice.adapter.in.http;

import com.github.gluhov.iotplatform.events.avro.DeviceEvent;
import com.github.gluhov.iotplatform.eventservice.adapter.out.clickhouse.ClickHouseEventReader;
import com.github.gluhov.iotplatform.eventservice.adapter.out.kafka.KafkaEventPublisher;
import com.github.gluhov.iotplatform.eventservice.api.EventsApi;
import com.github.gluhov.iotplatform.eventservice.api.model.Event;
import com.github.gluhov.iotplatform.eventservice.api.model.EventAccepted;
import com.github.gluhov.iotplatform.eventservice.api.model.EventPage;
import com.github.gluhov.iotplatform.eventservice.api.model.EventPublishRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.ObjectMapper;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;

@RestController
class EventsController implements EventsApi {
    private static final java.util.regex.Pattern DEVICE_ID = java.util.regex.Pattern.compile("^[^/\\s]+$");
    private final ClickHouseEventReader reader;
    private final KafkaEventPublisher publisher;
    private final ObjectMapper mapper;

    EventsController(ClickHouseEventReader reader, KafkaEventPublisher publisher, ObjectMapper mapper) {
        this.reader = reader;
        this.publisher = publisher;
        this.mapper = mapper;
    }

    @Override public ResponseEntity<Event> getEventById(String eventId) {
        return ResponseEntity.ok(reader.get(eventId));
    }

    @Override public ResponseEntity<EventPage> listDeviceEvents(String deviceId, OffsetDateTime from,
            OffsetDateTime to, Integer limit, String cursor) {
        if (deviceId == null || deviceId.isEmpty() || deviceId.length() > 128 || !DEVICE_ID.matcher(deviceId).matches()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "VALIDATION_FAILED");
        }
        return ResponseEntity.ok(reader.list(deviceId, from, to, limit, cursor));
    }

    @Override public ResponseEntity<EventAccepted> publishEvent(EventPublishRequest request) {
        if (request.getEventId().isBlank() || request.getDeviceId().isBlank() || request.getEventType().isBlank()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        var event = DeviceEvent.newBuilder().setEventId(request.getEventId()).setDeviceId(request.getDeviceId())
                .setTimestampMs(request.getTimestampMs()).setEventType(request.getEventType()).setDevice(null)
                .setSourceSystem(EventSecurity.sourceSystem())
                .setPayload(request.getPayload() == null ? null : mapper.writeValueAsString(request.getPayload())).build();
        publisher.publish(event);
        return ResponseEntity.accepted().body(new EventAccepted(request.getEventId(), OffsetDateTime.now(ZoneOffset.UTC)));
    }
}
