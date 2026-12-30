package com.github.gluhov.iotplatform.eventservice;

import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.Yaml;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * {@code Event.payload} в контракте допускает явный {@code null} (FR-001): строковый или невалидный
 * payload читается как {@code payload=null}, а JSON-объект остаётся объектом.
 * Файл контракта читается из модуля event-service-client; рабочий каталог тестов - каталог модуля сервиса.
 */
class EventContractTest {

    private static final Path CONTRACT = Path.of("../event-service-client/src/main/openapi/event-service.yaml");

    @Test
    @SuppressWarnings("unchecked")
    void givenEventPayloadSchema_whenContractRead_thenNullableAllowed() throws Exception {
        Map<String, Object> contract = new Yaml().load(Files.readString(CONTRACT));
        Map<String, Object> schemas = (Map<String, Object>) ((Map<String, Object>) contract.get("components")).get("schemas");
        Map<String, Object> event = (Map<String, Object>) schemas.get("Event");
        Map<String, Object> properties = (Map<String, Object>) event.get("properties");
        Map<String, Object> payload = (Map<String, Object>) properties.get("payload");

        assertNotNull(payload, "В схеме Event нет свойства payload");
        assertEquals(Boolean.TRUE, payload.get("nullable"), "Event.payload должен допускать явный null по FR-001");
    }
}
