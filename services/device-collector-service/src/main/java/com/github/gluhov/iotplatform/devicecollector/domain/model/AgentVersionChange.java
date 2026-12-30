package com.github.gluhov.iotplatform.devicecollector.domain.model;

import java.time.Instant;

/** Подтверждённая команда саги изменения желаемой версии агента. */
public record AgentVersionChange(String deviceId, String operationId, String stepId, Action action,
                                 String targetVersion, Instant acceptedAt) {
    public enum Action { SET, RESTORE }
}
