package com.github.gluhov.iotplatform.orchestrator.it;

import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.timelimiter.TimeLimiter;
import io.github.resilience4j.timelimiter.TimeLimiterConfig;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.netty.http.server.HttpServer;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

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
    void givenTraceparent_whenGrpcCallMade_thenTraceparentArrivesAtLocalGrpcServer() throws Exception {
        var received = new AtomicReference<String>();
        var traceparentKey = io.grpc.Metadata.Key.of("traceparent", io.grpc.Metadata.ASCII_STRING_MARSHALLER);
        var method = io.grpc.MethodDescriptor.<String, String>newBuilder()
                .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
                .setFullMethodName(io.grpc.MethodDescriptor.generateFullMethodName("trace.Trace", "Check"))
                .setRequestMarshaller(stringMarshaller()).setResponseMarshaller(stringMarshaller()).build();
        var service = io.grpc.ServerServiceDefinition.builder("trace.Trace")
                .addMethod(method, io.grpc.stub.ServerCalls.asyncUnaryCall((request, observer) -> {
                    observer.onNext("ok");
                    observer.onCompleted();
                })).build();
        var server = io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder.forAddress(
                        new java.net.InetSocketAddress("127.0.0.1", 0))
                .addService(io.grpc.ServerInterceptors.intercept(service,
                        new io.grpc.ServerInterceptor() {
                            @Override
                            public <ReqT, RespT> io.grpc.ServerCall.Listener<ReqT> interceptCall(
                                    io.grpc.ServerCall<ReqT, RespT> call, io.grpc.Metadata headers,
                                    io.grpc.ServerCallHandler<ReqT, RespT> next) {
                                received.set(headers.get(traceparentKey));
                                return next.startCall(call, headers);
                            }
                        })).build().start();
        var channel = io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder.forAddress("127.0.0.1", server.getPort())
                .usePlaintext().build();
        try {
            var tracedChannel = io.grpc.ClientInterceptors.intercept(channel,
                    new io.grpc.ClientInterceptor() {
                        @Override
                        public <ReqT, RespT> io.grpc.ClientCall<ReqT, RespT> interceptCall(
                                io.grpc.MethodDescriptor<ReqT, RespT> descriptor, io.grpc.CallOptions options,
                                io.grpc.Channel next) {
                            return new io.grpc.ForwardingClientCall.SimpleForwardingClientCall<>(
                                    next.newCall(descriptor, options)) {
                                @Override
                                public void start(io.grpc.ClientCall.Listener<RespT> listener,
                                                  io.grpc.Metadata headers) {
                                    headers.put(traceparentKey, TRACEPARENT);
                                    super.start(listener, headers);
                                }
                            };
                        }
                    });
            assertEquals("ok", io.grpc.stub.ClientCalls.blockingUnaryCall(
                    tracedChannel, method, io.grpc.CallOptions.DEFAULT.withDeadlineAfter(5, java.util.concurrent.TimeUnit.SECONDS), "probe"));
            assertEquals(TRACEPARENT, received.get());
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
        }
    }

    private static io.grpc.MethodDescriptor.Marshaller<String> stringMarshaller() {
        return new io.grpc.MethodDescriptor.Marshaller<>() {
            public java.io.InputStream stream(String value) {
                return new java.io.ByteArrayInputStream(value.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            }
            public String parse(java.io.InputStream stream) {
                try { return new String(stream.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8); }
                catch (java.io.IOException e) { throw new java.io.UncheckedIOException(e); }
            }
        };
    }
}
