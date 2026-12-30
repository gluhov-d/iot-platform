package com.github.gluhov.iotplatform.devicecollector.domain.model;

/** Исход команды в журнале device_agent_changes и версия строки устройства после шага (для порога кэша). */
public record AgentVersionChangeResult(String deviceId, String stepId, String operationId, String result,
                                       String oldVersion, String newVersion, String routerId, String reason, long version) {
    public AgentVersionChangeResult(String deviceId, String stepId, String operationId, String result,
                                    String oldVersion, String newVersion, String routerId, String reason) {
        this(deviceId, stepId, operationId, result, oldVersion, newVersion, routerId, reason, 0L);
    }

    public boolean applied() { return "APPLIED".equals(result); }

    public AgentVersionChangeResult withVersion(long value) {
        return new AgentVersionChangeResult(deviceId, stepId, operationId, result, oldVersion, newVersion, routerId, reason, value);
    }
}
