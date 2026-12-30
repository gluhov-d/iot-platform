package com.github.gluhov.iotplatform.orchestrator.adapter.out.grpc;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.auth.ServiceTokenClient;
import com.github.gluhov.iotplatform.orchestrator.config.OutboundPolicy;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga;
import com.github.gluhov.iotplatform.router.v1.CancelCommandRequest;
import com.github.gluhov.iotplatform.router.v1.CommandStatus;
import com.github.gluhov.iotplatform.router.v1.CreateCommandRequest;
import com.github.gluhov.iotplatform.router.v1.GetCommandRequest;
import com.github.gluhov.iotplatform.router.v1.FindCommandByRequestIdRequest;
import com.github.gluhov.iotplatform.router.v1.RouterAdminServiceGrpc;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.MetadataUtils;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@ConditionalOnProperty(name = "saga.enabled", havingValue = "true")
public final class RouterSagaClient {
    public record Result(AgentUpdateSaga.Outcome outcome, String commandId) {}

    private static final Metadata.Key<String> AUTHORIZATION = Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
    private static final Metadata.Key<String> TRACEPARENT = Metadata.Key.of("traceparent", Metadata.ASCII_STRING_MARSHALLER);
    private final RouterAdminServiceGrpc.RouterAdminServiceFutureStub stub;
    private final io.grpc.ManagedChannel channel;
    private final ServiceTokenClient tokens;
    private final OutboundPolicy policy;
    private final Duration deadline;

    @org.springframework.beans.factory.annotation.Autowired
    public RouterSagaClient(ServiceTokenClient tokens, OutboundPolicy policy,
                            @Value("${router-manager.grpc-target}") String target,
                            @Value("${router-manager.grpc-deadline}") Duration deadline) {
        this(io.grpc.ManagedChannelBuilder.forTarget(target).usePlaintext().build(), tokens, policy, deadline);
    }

    RouterSagaClient(io.grpc.ManagedChannel channel, ServiceTokenClient tokens, OutboundPolicy policy, Duration deadline) {
        this.channel = channel;
        this.stub = RouterAdminServiceGrpc.newFutureStub(channel);
        this.tokens = tokens;
        this.policy = policy;
        this.deadline = deadline;
    }

    RouterSagaClient(RouterAdminServiceGrpc.RouterAdminServiceFutureStub stub, ServiceTokenClient tokens,
                     OutboundPolicy policy, Duration deadline) {
        this.channel = null;
        this.stub = stub;
        this.tokens = tokens;
        this.policy = policy;
        this.deadline = deadline;
    }

    public Mono<Result> create(UUID operationId, String routerId, String version, String traceparent, boolean lookup) {
        String requestId = operationId + ":router-create";
        return token()
                .flatMap(token -> policy.call("router-manager", lookup, () -> {
                    var callStub = callStub(token, traceparent);
                    if (lookup) {
                        var request = FindCommandByRequestIdRequest.newBuilder().setRouterId(routerId)
                                .setRequestId(requestId).build();
                        return invoke(callStub.findCommandByRequestId(request))
                                .map(response -> response.hasCommand()
                                        && matches(response.getCommand(), routerId, version)
                                        ? new Result(AgentUpdateSaga.Outcome.CONFIRMED, response.getCommand().getCommandId())
                                        : new Result(AgentUpdateSaga.Outcome.CONFLICT, null));
                    }
                    var request = CreateCommandRequest.newBuilder().setRouterId(routerId)
                            .setType(com.github.gluhov.iotplatform.router.v1.CommandType.COMMAND_TYPE_UPDATE_AGENT)
                            .putParams("version", version).setRequestId(requestId).build();
                    return invoke(callStub.createCommand(request))
                            .map(response -> response.hasCommand()
                                    && matches(response.getCommand(), routerId, version)
                                    ? new Result(AgentUpdateSaga.Outcome.CONFIRMED, response.getCommand().getCommandId())
                                    : new Result(AgentUpdateSaga.Outcome.UNKNOWN, null));
                })).onErrorResume(error -> Mono.just(failure(error, null, !lookup)));
    }

    public Mono<Result> cancel(String commandId, String traceparent, boolean lookup) {
        return token()
                .flatMap(token -> policy.call("router-manager", lookup, () -> {
                    var callStub = callStub(token, traceparent);
                    if (lookup) {
                        return invoke(callStub.getCommand(GetCommandRequest.newBuilder().setCommandId(commandId).build()))
                                .map(response -> response.hasCommand()
                                        && response.getCommand().getCommandId().equals(commandId)
                                        ? cancelLookup(response.getCommand().getStatus(), commandId)
                                        : new Result(AgentUpdateSaga.Outcome.UNKNOWN, commandId));
                    }
                    var request = CancelCommandRequest.newBuilder().setCommandId(commandId).build();
                    return invoke(callStub.cancelCommand(request))
                            .map(response -> new Result(response.getStatus() == CommandStatus.COMMAND_STATUS_CANCELLED
                                    ? AgentUpdateSaga.Outcome.CONFIRMED : AgentUpdateSaga.Outcome.UNKNOWN, commandId));
                })).onErrorResume(error -> Mono.just(failure(error, commandId, false)));
    }

    private Mono<String> token() {
        // Токен получается до повтора и breaker целевого сервиса: ошибка Keycloak не является сбоем router-manager.
        return tokens.token("router-manager")
                .onErrorMap(error -> new OutboundPolicy.NotSentException("Не получен служебный токен router-manager", error));
    }

    private static boolean matches(com.github.gluhov.iotplatform.router.v1.Command command,
                                   String routerId, String version) {
        return command.getRouterId().equals(routerId)
                && command.getType() == com.github.gluhov.iotplatform.router.v1.CommandType.COMMAND_TYPE_UPDATE_AGENT
                && command.getParamsMap().getOrDefault("version", "").equals(version)
                && !command.getCommandId().isBlank()
                && command.getStatus() != CommandStatus.COMMAND_STATUS_CANCELLED
                && command.getStatus() != CommandStatus.COMMAND_STATUS_UNSPECIFIED;
    }

    private static Result cancelLookup(CommandStatus status, String commandId) {
        if (status == CommandStatus.COMMAND_STATUS_CANCELLED)
            return new Result(AgentUpdateSaga.Outcome.CONFIRMED, commandId);
        if (status == CommandStatus.COMMAND_STATUS_NEW)
            return new Result(AgentUpdateSaga.Outcome.UNKNOWN, commandId);
        return new Result(AgentUpdateSaga.Outcome.CONFLICT, commandId);
    }

    @jakarta.annotation.PreDestroy
    void closeChannel() {
        if (channel != null) channel.shutdown();
    }

    private RouterAdminServiceGrpc.RouterAdminServiceFutureStub callStub(String token, String traceparent) {
        Metadata metadata = new Metadata();
        metadata.put(AUTHORIZATION, "Bearer " + token);
        if (traceparent != null && !traceparent.isBlank()) metadata.put(TRACEPARENT, traceparent);
        return stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata))
                .withDeadlineAfter(deadline.toNanos(), TimeUnit.NANOSECONDS);
    }

    private static Result failure(Throwable error, String commandId, boolean create) {
        Throwable cause = error;
        while ((cause instanceof java.io.IOException || cause instanceof java.util.concurrent.ExecutionException
                || cause instanceof java.util.concurrent.CompletionException) && cause.getCause() != null) {
            cause = cause.getCause();
        }
        if (OutboundPolicy.notSent(cause)) {
            // До отправки: для создания команды доказанный отказ, для чтения/отмены исход ещё не наблюдался.
            return new Result(create ? AgentUpdateSaga.Outcome.REJECTED : AgentUpdateSaga.Outcome.UNKNOWN, commandId);
        }
        if (cause instanceof io.grpc.StatusException || cause instanceof io.grpc.StatusRuntimeException) {
            Status status = Status.fromThrowable(cause);
            if (status.getCode() == Status.Code.ABORTED || status.getCode() == Status.Code.FAILED_PRECONDITION)
                return new Result(AgentUpdateSaga.Outcome.CONFLICT, commandId);
            if (create && status.getCode() == Status.Code.INVALID_ARGUMENT)
                return new Result(AgentUpdateSaga.Outcome.REJECTED, commandId);
            com.google.rpc.Status rpcStatus = StatusProto.fromThrowable(cause);
            com.google.rpc.ErrorInfo info = rpcStatus == null ? null : rpcStatus.getDetailsList().stream()
                    .filter(detail -> detail.is(com.google.rpc.ErrorInfo.class))
                    .map(detail -> {
                        try { return detail.unpack(com.google.rpc.ErrorInfo.class); }
                        catch (com.google.protobuf.InvalidProtocolBufferException ignored) { return null; }
                    }).filter(java.util.Objects::nonNull).findFirst().orElse(null);
            if (create && status.getCode() == Status.Code.UNAVAILABLE && info != null && "COMMAND_NOT_CREATED".equals(info.getReason()))
                return new Result(AgentUpdateSaga.Outcome.REJECTED, commandId);
        }
        return new Result(AgentUpdateSaga.Outcome.UNKNOWN, commandId);
    }

    private static <T> Mono<T> invoke(com.google.common.util.concurrent.ListenableFuture<T> future) {
        return Mono.create(sink -> future.addListener(() -> {
            try {
                sink.success(future.get()); // listener runs only after completion
            } catch (Exception error) {
                Throwable cause = reactor.core.Exceptions.unwrap(error);
                while ((cause instanceof java.util.concurrent.ExecutionException
                        || cause instanceof java.util.concurrent.CompletionException) && cause.getCause() != null) {
                    cause = cause.getCause();
                }
                Status status = Status.fromThrowable(cause);
                if (status.getCode() == Status.Code.UNAVAILABLE) {
                    sink.error(new java.io.IOException("router-manager unavailable", cause));
                } else if (status.getCode() == Status.Code.DEADLINE_EXCEEDED) {
                    sink.error(new java.util.concurrent.TimeoutException("router-manager deadline exceeded"));
                } else {
                    sink.error(cause);
                }
            }
        }, com.google.common.util.concurrent.MoreExecutors.directExecutor()));
    }
}
