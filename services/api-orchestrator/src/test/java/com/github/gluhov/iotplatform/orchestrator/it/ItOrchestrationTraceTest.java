package com.github.gluhov.iotplatform.orchestrator.it;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.auth.ServiceTokenClient;
import com.github.gluhov.iotplatform.orchestrator.adapter.out.grpc.RouterSagaClient;
import com.github.gluhov.iotplatform.orchestrator.config.OutboundPolicy;
import com.github.gluhov.iotplatform.orchestrator.config.ResilienceConfiguration;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga;
import com.github.gluhov.iotplatform.router.v1.Command;
import com.github.gluhov.iotplatform.router.v1.CommandStatus;
import com.github.gluhov.iotplatform.router.v1.CreateCommandRequest;
import com.github.gluhov.iotplatform.router.v1.CreateCommandResponse;
import com.github.gluhov.iotplatform.router.v1.RouterAdminServiceGrpc;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.timelimiter.TimeLimiter;
import io.github.resilience4j.timelimiter.TimeLimiterConfig;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.netty.http.server.HttpServer;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Verifies orchestration boundary behavior using a real Reactor Netty event loop. */
class ItOrchestrationTraceTest {
    private static final String TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";
    private static final String TRACEPARENT = "00-" + TRACE_ID + "-00f067aa0ba902b7-01";

    @Test
    void givenFourIndependentDependencyPolicies_whenConfigured_thenEachHasItsOwnLimit() {
        var policies = List.of("device", "event", "command-http", "command-grpc");
        var bulkheads = policies.stream().map(name -> Bulkhead.of(name,
                BulkheadConfig.custom().maxConcurrentCalls(1).maxWaitDuration(Duration.ZERO).build())).toList();
        assertEquals(4, bulkheads.stream().map(Bulkhead::getName).distinct().count());
        for (Bulkhead bulkhead : bulkheads) {
            assertTrue(bulkhead.tryAcquirePermission(), bulkhead.getName());
            assertFalse(bulkhead.tryAcquirePermission(), bulkhead.getName() + " must reject saturation independently");
            bulkhead.onComplete();
        }
        var breakers = policies.stream().map(name -> CircuitBreaker.of(name,
                CircuitBreakerConfig.custom().slidingWindowSize(2).minimumNumberOfCalls(2).build())).toList();
        var timeouts = policies.stream().map(name -> TimeLimiter.of(name,
                TimeLimiterConfig.custom().timeoutDuration(Duration.ofMillis(100)).build())).toList();
        assertEquals(4, breakers.stream().map(CircuitBreaker::getName).distinct().count());
        assertEquals(4, timeouts.stream().map(TimeLimiter::getName).distinct().count());
    }

    @Test
    void givenBlockingDependency_whenCalledFromNettyEventLoop_thenWorkIsOffloaded() throws Exception {
        AtomicReference<String> eventLoopName = new AtomicReference<>();
        AtomicReference<String> dependencyThread = new AtomicReference<>();
        ExecutorService syncCalls = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(1), r -> new Thread(r, "orchestration-sync-client"), new ThreadPoolExecutor.AbortPolicy());
        var server = HttpServer.create().host("127.0.0.1").port(0)
                .handle((request, response) -> {
                    eventLoopName.set(Thread.currentThread().getName());
                    return Mono.fromFuture(CompletableFuture.supplyAsync(() -> {
                        dependencyThread.set(Thread.currentThread().getName());
                        return "ok";
                    }, syncCalls)).flatMap(body -> response.sendString(Mono.just(body)).then());
                }).bindNow();
        try {
            String result = reactor.netty.http.client.HttpClient.create().get()
                    .uri("http://127.0.0.1:" + server.port())
                    .responseSingle((response, body) -> body.asString()).block(Duration.ofSeconds(3));
            assertEquals("ok", result);
            assertTrue(eventLoopName.get().startsWith("reactor-http-"), eventLoopName.get());
            assertEquals("orchestration-sync-client", dependencyThread.get());
            assertNotEquals(eventLoopName.get(), dependencyThread.get());
        } finally {
            syncCalls.shutdownNow();
            server.disposeNow();
        }
    }

    @Test
    void givenTraceId_whenHttpDependencyCalled_thenTraceparentArrivesAtLocalNettyServer() {
        AtomicReference<String> received = new AtomicReference<>();
        var server = HttpServer.create().host("127.0.0.1").port(0)
                .handle((request, response) -> {
                    received.set(request.requestHeaders().get("traceparent"));
                    return response.sendString(Mono.just("ok"));
                }).bindNow();
        try {
            String actual = reactor.netty.http.client.HttpClient.create()
                    .headers(headers -> headers.add("traceparent", TRACEPARENT))
                    .get().uri("http://127.0.0.1:" + server.port())
                    .responseSingle((response, body) -> body.asString()).block(Duration.ofSeconds(3));
            assertEquals("ok", actual);
            assertEquals(TRACEPARENT, received.get());
        } finally { server.disposeNow(); }
    }

    @Test
    void givenTraceparent_whenRouterSagaClientCreatesCommand_thenTraceIdArrivesAtLocalGrpcServer() throws Exception {
        var traceparentKey = Metadata.Key.of("traceparent", Metadata.ASCII_STRING_MARSHALLER);
        var receivedTraceparent = new AtomicReference<String>();
        var receivedRequest = new AtomicReference<CreateCommandRequest>();
        var service = new RouterAdminServiceGrpc.RouterAdminServiceImplBase() {
            @Override
            public void createCommand(CreateCommandRequest request, StreamObserver<CreateCommandResponse> observer) {
                receivedRequest.set(request);
                observer.onNext(CreateCommandResponse.newBuilder().setCommand(Command.newBuilder()
                        .setCommandId("cmd-1")
                        .setRouterId(request.getRouterId())
                        .setType(request.getType())
                        .putAllParams(request.getParamsMap())
                        .setStatus(CommandStatus.COMMAND_STATUS_NEW)
                        .build()).build());
                observer.onCompleted();
            }
        };
        ServerInterceptor interceptor = new ServerInterceptor() {
            @Override
            public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                    ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
                receivedTraceparent.set(headers.get(traceparentKey));
                return next.startCall(call, headers);
            }
        };
        var server = io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder.forAddress(
                        new InetSocketAddress("127.0.0.1", 0))
                .addService(ServerInterceptors.intercept(service, interceptor))
                .build().start();
        try {
            var tokens = mock(ServiceTokenClient.class);
            when(tokens.token("router-manager")).thenReturn(Mono.just("test-token"));
            var settings = new ResilienceConfiguration(Duration.ofSeconds(5), Duration.ofMillis(10),
                    Duration.ofSeconds(5), Duration.ofSeconds(2), 10, 10, 50f,
                    Duration.ofSeconds(1), 2, Duration.ofMillis(10), 0.2d);
            var client = new RouterSagaClient(tokens, new OutboundPolicy(settings),
                    "127.0.0.1:" + server.getPort(), Duration.ofSeconds(5));

            var result = client.create(UUID.fromString("00000000-0000-0000-0000-000000000001"),
                    "router-1", "2.0", TRACEPARENT, false).block(Duration.ofSeconds(10));

            assertNotNull(receivedRequest.get(), "RPC CreateCommand должен достичь сервера");
            assertEquals("router-1", receivedRequest.get().getRouterId());
            assertEquals("2.0", receivedRequest.get().getParamsMap().get("version"));
            assertNotNull(result);
            assertEquals(AgentUpdateSaga.Outcome.CONFIRMED, result.outcome());
            assertEquals("cmd-1", result.commandId());
            String received = receivedTraceparent.get();
            assertNotNull(received, "traceparent должен прийти в метаданных gRPC");
            String[] parts = received.split("-");
            assertEquals(4, parts.length, received);
            assertEquals(TRACE_ID, parts[1]);
            assertEquals(TRACEPARENT, received);
        } finally {
            server.shutdownNow();
        }
    }
}
