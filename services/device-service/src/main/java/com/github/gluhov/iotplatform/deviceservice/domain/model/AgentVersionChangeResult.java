package com.github.gluhov.iotplatform.deviceservice.domain.model;

/** Неизменяемый результат, сохранённый владельцем записи в первичном журнале. */
public record AgentVersionChangeResult(String deviceId, String stepId, String operationId, Result result,
                                       String oldVersion, String routerId) {
    public enum Result { APPLIED, REJECTED }
}
