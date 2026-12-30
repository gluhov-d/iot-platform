package com.github.gluhov.iotplatform.deviceservice.adapter.out.kafka;

import com.github.gluhov.iotplatform.deviceservice.config.CommandProperties;
import com.github.gluhov.iotplatform.deviceservice.domain.exception.CommandNotAcceptedException;
import com.github.gluhov.iotplatform.deviceservice.domain.exception.CommandOutcomeUnknownException;
import com.github.gluhov.iotplatform.deviceservice.domain.model.AgentVersionChange;
import com.github.gluhov.iotplatform.deviceservice.domain.port.out.AgentVersionChangePublisher;
import com.github.gluhov.iotplatform.events.avro.DeviceInfo;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Публикует UNKNOWN + agentVersionChange и ждёт подтверждение Kafka в заданный бюджет. */
@Component
public class KafkaAgentVersionChangePublisher implements AgentVersionChangePublisher {
    private final KafkaTemplate<String, DeviceInfo> template;
    private final CommandProperties properties;

    public KafkaAgentVersionChangePublisher(KafkaTemplate<String, DeviceInfo> template, CommandProperties properties) {
        this.template = template;
        this.properties = properties;
    }

    @Override
    public void publish(AgentVersionChange change) {
        DeviceInfo message = message(change);
        final java.util.concurrent.CompletableFuture<?> acknowledgement;
        try {
            acknowledgement = template.send(properties.devicesTopic(), change.deviceId(), message);
        } catch (RuntimeException e) {
            throw new CommandNotAcceptedException(change.deviceId(), e);
        }
        try {
            acknowledgement.get(properties.sendTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CommandOutcomeUnknownException(change.deviceId(), e);
        } catch (ExecutionException | TimeoutException e) {
            throw new CommandOutcomeUnknownException(change.deviceId(), e);
        }
    }

    private static DeviceInfo message(AgentVersionChange change) {
        var nested = com.github.gluhov.iotplatform.events.avro.AgentVersionChange.newBuilder()
                .setOperationId(change.operationId())
                .setStepId(change.stepId())
                .setAction(com.github.gluhov.iotplatform.events.avro.AgentVersionChangeAction.valueOf(
                        change.action().name()))
                .setTargetVersion(change.targetVersion())
                .build();
        long timestamp = change.acceptedAt().toEpochMilli();
        return DeviceInfo.newBuilder()
                .setDeviceId(change.deviceId())
                .setEmittedAtMs(timestamp)
                .setEventTimeMs(timestamp)
                .setEventId(change.stepId())
                .setEventType(com.github.gluhov.iotplatform.events.avro.DeviceUpsertEventType.SNAPSHOT)
                .setOperation(com.github.gluhov.iotplatform.events.avro.OperationType.UNKNOWN)
                .setDevice(null)
                .setAgentVersionChange(nested)
                .build();
    }
}
