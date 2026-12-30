package com.github.gluhov.iotplatform.orchestrator.adapter.out.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.auth.ServiceTokenClient;
import com.github.gluhov.iotplatform.orchestrator.config.OutboundPolicy;
import com.github.gluhov.iotplatform.orchestrator.config.ResilienceConfiguration;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga;
import com.github.gluhov.iotplatform.router.v1.CancelCommandResponse;
import com.github.gluhov.iotplatform.router.v1.Command;
import com.github.gluhov.iotplatform.router.v1.CommandStatus;
import com.github.gluhov.iotplatform.router.v1.CreateCommandResponse;
import com.github.gluhov.iotplatform.router.v1.FindCommandByRequestIdResponse;
import com.github.gluhov.iotplatform.router.v1.GetCommandResponse;
import com.github.gluhov.iotplatform.router.v1.RouterAdminServiceGrpc;
import com.google.common.util.concurrent.SettableFuture;
import com.google.rpc.ErrorInfo;
import io.grpc.Status;
import io.grpc.protobuf.StatusProto;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

class RouterSagaClientTest {
    private static final String TRACE = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";

    @Test
    void create_whenCommandConfirmed_returnsConfirmed() {
        var stub = stub();
        var future = SettableFuture.<CreateCommandResponse>create();
        future.set(CreateCommandResponse.newBuilder().setCommand(command("cmd-1")).build());
        when(stub.createCommand(any())).thenReturn(future);
        var result = client(stub).create(UUID.randomUUID(), "router-1", "2.0", TRACE, false).block();
        assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.CONFIRMED);
        assertThat(result.commandId()).isEqualTo("cmd-1");
    }

    @Test
    void create_whenLookupOnly_findsWithoutCreating() {
        var stub = stub();
        var future = SettableFuture.<FindCommandByRequestIdResponse>create();
        future.set(FindCommandByRequestIdResponse.newBuilder().setCommand(command("cmd-2")).build());
        when(stub.findCommandByRequestId(any())).thenReturn(future);
        var result = client(stub).create(UUID.randomUUID(), "router-1", "2.0", TRACE, true).block();
        assertThat(result.commandId()).isEqualTo("cmd-2");
        assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.CONFIRMED);
        verify(stub, never()).createCommand(any());
    }

    @Test
    void cancel_whenConfirmedCancelled_returnsConfirmed() {
        var stub = stub();
        var future = SettableFuture.<CancelCommandResponse>create();
        future.set(CancelCommandResponse.newBuilder().setStatus(CommandStatus.COMMAND_STATUS_CANCELLED).build());
        when(stub.cancelCommand(any())).thenReturn(future);
        var result = client(stub).cancel("cmd-1", TRACE, false).block();
        assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.CONFIRMED);
        assertThat(result.commandId()).isEqualTo("cmd-1");
    }

    @Test
    void cancel_whenLookupOnly_readsStatusWithoutCancel() {
        var stub = stub();
        var future = SettableFuture.<GetCommandResponse>create();
        future.set(GetCommandResponse.newBuilder().setCommand(Command.newBuilder().setCommandId("cmd-1")
                .setStatus(CommandStatus.COMMAND_STATUS_CANCELLED)).build());
        when(stub.getCommand(any())).thenReturn(future);

        var result = client(stub).cancel("cmd-1", TRACE, true).block();

        assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.CONFIRMED);
        verify(stub, never()).cancelCommand(any());
    }

    @Test
    void create_whenRouterConfirmsNotCreated_returnsRejected() {
        var stub = stub();
        var future = SettableFuture.<CreateCommandResponse>create();
        var rpcStatus = com.google.rpc.Status.newBuilder().setCode(Status.Code.UNAVAILABLE.value())
                .addDetails(com.google.protobuf.Any.pack(ErrorInfo.newBuilder()
                        .setReason("COMMAND_NOT_CREATED").build())).build();
        future.setException(StatusProto.toStatusRuntimeException(rpcStatus));
        when(stub.createCommand(any())).thenReturn(future);

        var result = client(stub).create(UUID.randomUUID(), "router-1", "2.0", TRACE, false).block();

        assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.REJECTED);
    }

    @Test
    void create_whenFailureIsNotConfirmed_returnsUnknown() {
        var stub = stub();
        var future = SettableFuture.<CreateCommandResponse>create();
        future.setException(Status.UNAVAILABLE.asRuntimeException());
        when(stub.createCommand(any())).thenReturn(future);

        var result = client(stub).create(UUID.randomUUID(), "router-1", "2.0", TRACE, false).block();

        assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.UNKNOWN);
    }

    @Test
    void create_whenInvalidArgument_returnsRejected() {
        var stub = stub();
        var future = SettableFuture.<CreateCommandResponse>create();
        future.setException(Status.INVALID_ARGUMENT.asRuntimeException());
        when(stub.createCommand(any())).thenReturn(future);
        var result = client(stub).create(UUID.randomUUID(), "router-1", "2.0", TRACE, false).block();
        assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.REJECTED);
    }

    @Test
    void create_whenKeycloakUnavailable_thenSingleTokenPostAndNoGrpcCall() {
        var tokenCalls = new java.util.concurrent.atomic.AtomicInteger();
        org.springframework.web.reactive.function.client.ExchangeFunction auth = request -> {
            tokenCalls.incrementAndGet();
            return Mono.just(org.springframework.web.reactive.function.client.ClientResponse
                    .create(org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE).header("Content-Type", "application/json")
                    .body("{}").build());
        };
        var settings = new ResilienceConfiguration(Duration.ofSeconds(5), Duration.ofMillis(10),
                Duration.ofSeconds(5), Duration.ofSeconds(2), 10, 10, 50f,
                Duration.ofSeconds(1), 2, Duration.ofMillis(10), 0.2d);
        var policy = new OutboundPolicy(settings);
        var tokens = new ServiceTokenClient(org.springframework.web.reactive.function.client.WebClient.builder()
                .exchangeFunction(auth).build(), "http://auth/token", "orchestrator", "secret", Duration.ofSeconds(5),
                Duration.ofSeconds(2), mock(org.springframework.security.oauth2.jwt.ReactiveJwtDecoder.class), policy);
        var stub = stub();
        var client = new RouterSagaClient(stub, tokens, policy, Duration.ofSeconds(1));
        var result = client.create(UUID.randomUUID(), "router-1", "2.0", TRACE, false).block();
        assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.REJECTED);
        assertThat(tokenCalls).hasValue(1);
        verify(stub, never()).createCommand(any());
    }

    @Test
    void create_whenLookupKeycloakUnavailable_thenUnknownAndNoGrpcCall() {
        var tokens = mock(ServiceTokenClient.class);
        when(tokens.token("router-manager")).thenReturn(Mono.error(new RuntimeException("keycloak")));
        var stub = stub();
        var client = new RouterSagaClient(stub, tokens, new OutboundPolicy(settings(2, 1)), Duration.ofSeconds(1));

        var result = client.create(UUID.randomUUID(), "router-1", "2.0", TRACE, true).block();

        assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.UNKNOWN);
        verify(stub, never()).findCommandByRequestId(any());
        verify(stub, never()).createCommand(any());
    }

    @Test
    void create_whenLookupBreakerOpen_thenUnknownWithoutGrpcCall() {
        var stub = stub();
        var future = SettableFuture.<FindCommandByRequestIdResponse>create();
        future.setException(Status.UNAVAILABLE.asRuntimeException());
        when(stub.findCommandByRequestId(any())).thenReturn(future);
        var tokens = mock(ServiceTokenClient.class);
        when(tokens.token("router-manager")).thenReturn(Mono.just("test-token"));
        var client = new RouterSagaClient(stub, tokens, new OutboundPolicy(settings(2, 1)), Duration.ofSeconds(1));

        for (int i = 0; i < 2; i++) {
            var result = client.create(UUID.randomUUID(), "router-1", "2.0", TRACE, true).block();
            assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.UNKNOWN);
        }
        var result = client.create(UUID.randomUUID(), "router-1", "2.0", TRACE, true).block();

        assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.UNKNOWN);
        verify(stub, times(2)).findCommandByRequestId(any());
        verify(stub, never()).createCommand(any());
    }

    @Test
    void create_whenSendBreakerOpen_thenRejectedWithoutGrpcCall() {
        var stub = stub();
        var future = SettableFuture.<CreateCommandResponse>create();
        future.setException(Status.UNAVAILABLE.asRuntimeException());
        when(stub.createCommand(any())).thenReturn(future);
        var tokens = mock(ServiceTokenClient.class);
        when(tokens.token("router-manager")).thenReturn(Mono.just("test-token"));
        var client = new RouterSagaClient(stub, tokens, new OutboundPolicy(settings(2, 1)), Duration.ofSeconds(1));

        for (int i = 0; i < 2; i++) {
            var result = client.create(UUID.randomUUID(), "router-1", "2.0", TRACE, false).block();
            assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.UNKNOWN);
        }
        var result = client.create(UUID.randomUUID(), "router-1", "2.0", TRACE, false).block();

        assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.REJECTED);
        verify(stub, times(2)).createCommand(any());
    }

    @Test
    void cancel_whenTokenUnavailable_thenUnknownForLookupAndSend() {
        var stub = stub();
        var tokens = mock(ServiceTokenClient.class);
        when(tokens.token("router-manager")).thenReturn(Mono.error(new RuntimeException("keycloak")));
        var client = new RouterSagaClient(stub, tokens, new OutboundPolicy(settings(2, 1)), Duration.ofSeconds(1));

        assertThat(client.cancel("cmd-1", TRACE, true).block().outcome()).isEqualTo(AgentUpdateSaga.Outcome.UNKNOWN);
        assertThat(client.cancel("cmd-1", TRACE, false).block().outcome()).isEqualTo(AgentUpdateSaga.Outcome.UNKNOWN);
        verify(stub, never()).getCommand(any());
        verify(stub, never()).cancelCommand(any());
    }

    private static Command command(String id) {
        return Command.newBuilder().setCommandId(id).setRouterId("router-1")
                .setType(com.github.gluhov.iotplatform.router.v1.CommandType.COMMAND_TYPE_UPDATE_AGENT)
                .putParams("version", "2.0").setStatus(CommandStatus.COMMAND_STATUS_NEW).build();
    }

    private static ResilienceConfiguration settings(int windowSize, int maxAttempts) {
        return new ResilienceConfiguration(Duration.ofSeconds(5), Duration.ofMillis(10),
                Duration.ofSeconds(5), Duration.ofSeconds(2), 10, windowSize, 50f,
                Duration.ofSeconds(5), maxAttempts, Duration.ofMillis(10), 0.2d);
    }

    @Test
    void givenOtherVersion_whenLookingUp_thenNeverConfirmCreation() {
        var stub = stub();
        var future = SettableFuture.<FindCommandByRequestIdResponse>create();
        future.set(FindCommandByRequestIdResponse.newBuilder().setCommand(command("cmd-2")).build());
        when(stub.findCommandByRequestId(any())).thenReturn(future);
        var result = client(stub).create(UUID.randomUUID(), "router-1", "3.0", TRACE, true).block();
        assertThat(result.outcome()).isEqualTo(AgentUpdateSaga.Outcome.CONFLICT);
        verify(stub, never()).createCommand(any());
    }

    private RouterAdminServiceGrpc.RouterAdminServiceFutureStub stub() {
        var stub = mock(RouterAdminServiceGrpc.RouterAdminServiceFutureStub.class);
        when(stub.withInterceptors(any())).thenReturn(stub);
        when(stub.withDeadlineAfter(any(Long.class), any())).thenReturn(stub);
        return stub;
    }

    private RouterSagaClient client(RouterAdminServiceGrpc.RouterAdminServiceFutureStub stub) {
        var tokens = mock(ServiceTokenClient.class);
        when(tokens.token("router-manager")).thenReturn(Mono.just("test-token"));
        var settings = new ResilienceConfiguration(Duration.ofSeconds(5), Duration.ofMillis(10),
                Duration.ofSeconds(5), Duration.ofSeconds(2), 10, 10, 50f,
                Duration.ofSeconds(1), 2, Duration.ofMillis(10), 0.2d);
        return new RouterSagaClient(stub, tokens, new OutboundPolicy(settings), Duration.ofSeconds(1));
    }
}
