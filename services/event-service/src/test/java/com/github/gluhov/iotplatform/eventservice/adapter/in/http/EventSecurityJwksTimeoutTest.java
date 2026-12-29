package com.github.gluhov.iotplatform.eventservice.adapter.in.http;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.springframework.security.oauth2.jwt.JwtException;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventSecurityJwksTimeoutTest {
    @Test
    void givenSlowJwks_whenDecoding_thenReadTimeoutBoundsTheRequest() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var executor = Executors.newSingleThreadExecutor();
        var requestReceived = new AtomicBoolean();
        server.setExecutor(executor);
        server.createContext("/realms/iot-platform/protocol/openid-connect/certs", exchange -> {
            requestReceived.set(true);
            try {
                Thread.sleep(5_000);
                exchange.sendResponseHeaders(200, 2);
                exchange.getResponseBody().write("{}".getBytes());
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        server.start();
        try {
            String issuer = "http://127.0.0.1:" + server.getAddress().getPort() + "/realms/iot-platform";
            var decoder = new EventSecurity().decoder(issuer, Duration.ofMillis(300), Duration.ofSeconds(2));
            long started = System.nanoTime();
            assertThrows(JwtException.class, () -> decoder.decode(
                    "eyJhbGciOiJSUzI1NiJ9.eyJpc3MiOiJ4In0.c2ln"));
            assertTrue(requestReceived.get(), "Decoder did not request JWKS from the loopback server");
            long elapsedMillis = Duration.ofNanos(System.nanoTime() - started).toMillis();
            assertTrue(elapsedMillis >= 1_500 && elapsedMillis < 3_500,
                    "JWKS request did not honor configured read timeout: " + elapsedMillis + "ms");
        } finally {
            server.stop(0);
            executor.shutdownNow();
        }
    }
}
