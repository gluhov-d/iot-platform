package com.github.gluhov.iotplatform.deviceservice.domain.exception;

/** Kafka не подтвердила и не опровергла запись; безопасно только сверять по стабильному stepId. */
public class CommandOutcomeUnknownException extends RuntimeException {
    private final String deviceId;

    public CommandOutcomeUnknownException(String deviceId, Throwable cause) {
        super("Kafka outcome is unknown for device " + deviceId, cause);
        this.deviceId = deviceId;
    }

    public String getDeviceId() {
        return deviceId;
    }
}
