package com.github.gluhov.iotplatform.orchestrator.it;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** Общая с проверками сессии авторизация, но настоящие HTTP-вызовы обоих ресурсов. */
interface ItDeviceWithEventsTest {
    ObjectMapper MAPPER = new ObjectMapper();
    AtomicInteger FAILED_DEVICE_EVENTS = new AtomicInteger();
    HttpServer RESOURCES = resources();

    HttpResponse<String> readWithEvents(String device) throws Exception;

    static String resourceUrl() { return "http://127.0.0.1:" + RESOURCES.getAddress().getPort(); }

    @AfterAll static void stopResources() { RESOURCES.stop(0); }

    private static HttpServer resources() {
        try {
            var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/api/v1/devices/", exchange -> {
                try (exchange) {
                    String path = exchange.getRequestURI().getPath();
                    boolean events = path.endsWith("/events");
                    String id = path.split("/")[4];
                    if (events && id.equals("broken")) FAILED_DEVICE_EVENTS.incrementAndGet();
                    var headers = exchange.getRequestHeaders();
                    String authorization = headers.getFirst("Authorization");
                    if (headers.containsKey("Cookie") || authorization == null || !authorization.startsWith("Bearer ")) {
                        exchange.sendResponseHeaders(401, -1);
                        return;
                    }
                    var jwt = MAPPER.readTree(Base64.getUrlDecoder().decode(authorization.split("\\.")[1]));
                    var audience = jwt.path("aud");
                    String target = events ? "event-service" : "device-service";
                    if (!target.equals(audience.isArray() ? audience.path(0).asText() : audience.asText())
                            || !"api-orchestrator-internal".equals(jwt.path("azp").asText())) {
                        exchange.sendResponseHeaders(403, -1);
                        return;
                    }
                    int status = id.equals("broken") || events && id.equals("partial") ? 503
                            : events && id.equals("denied") ? 403 : 200;
                    String body = status != 200 ? "{}" : !events ? """
                            {"deviceId":"%s","tenantId":"tenant","deviceType":"sensor","status":"ACTIVE",
                             "settings":{},"attributes":{},"sensors":[],"version":1}
                            """.formatted(id) : id.equals("empty") ? "{\"items\":[]}" : """
                            {"items":[{"eventId":"e1","deviceId":"full","timestampMs":1796083200000,
                              "eventType":"STATUS","payload":{"internal":"private-data"}}]}
                            """;
                    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(status, bytes.length);
                    exchange.getResponseBody().write(bytes);
                }
            });
            server.start();
            return server;
        } catch (IOException error) { throw new UncheckedIOException(error); }
    }

    @Test default void givenEventOutage_whenReading_thenKeepDeviceAndExplicitNulls() throws Exception {
        var response = readWithEvents("partial");
        assertEquals(200, response.statusCode());
        var body = MAPPER.readTree(response.body());
        assertEquals("partial", body.at("/device/deviceId").asText());
        assertEquals("UNAVAILABLE", body.path("eventsStatus").asText());
        assertTrue(body.path("events").isNull());
        assertTrue(body.path("nextCursor").isNull());
    }

    @Test default void givenHealthyResources_whenReading_thenDistinguishEmptyAndHidePayload() throws Exception {
        var response = readWithEvents("full");
        assertEquals(200, response.statusCode());
        assertFalse(response.body().contains("private-data"));
        var body = MAPPER.readTree(response.body());
        assertEquals("AVAILABLE", body.path("eventsStatus").asText());
        assertEquals("e1", body.at("/events/0/eventId").asText());
        assertFalse(body.at("/events/0").has("payload"));
        var empty = MAPPER.readTree(readWithEvents("empty").body());
        assertEquals("AVAILABLE", empty.path("eventsStatus").asText());
        assertTrue(empty.path("events").isArray() && empty.path("events").isEmpty());
    }

    @Test default void givenDeviceUnavailable_whenReading_thenFailBeforeEvents() throws Exception {
        assertEquals(503, readWithEvents("broken").statusCode());
        assertEquals(0, FAILED_DEVICE_EVENTS.get());
    }

    @Test default void givenDownstreamAuthFailure_whenReading_thenNeverReturnPartial() throws Exception {
        assertEquals(503, readWithEvents("denied").statusCode());
    }

    @Test default void givenInvalidDeviceId_whenReading_thenBadRequestBeforeDownstream() throws Exception {
        var response = readWithEvents("a%20b");
        assertEquals(400, response.statusCode(), response.body());
        assertEquals("VALIDATION_FAILED", MAPPER.readTree(response.body()).path("code").asText());
    }
}
