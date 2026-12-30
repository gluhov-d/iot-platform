package com.github.gluhov.iotplatform.deviceservice.domain.model;

import java.time.Instant;

/** Команда изменения desired agent version; прошивка устройства не является частью команды. */
public record AgentVersionChange(String deviceId, String operationId, String stepId, Action action,
                                 String targetVersion, Instant acceptedAt) {
    public enum Action { SET, RESTORE }
}
