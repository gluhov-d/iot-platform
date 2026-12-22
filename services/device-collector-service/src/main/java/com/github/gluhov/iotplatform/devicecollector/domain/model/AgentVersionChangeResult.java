package com.github.gluhov.iotplatform.devicecollector.domain.model;

/** Исход команды в журнале device_agent_changes. */
public record AgentVersionChangeResult(String deviceId, String stepId, String operationId, String result,
                                       String oldVersion, String newVersion, String routerId, String reason) {
    public boolean applied() { return "APPLIED".equals(result); }
}
