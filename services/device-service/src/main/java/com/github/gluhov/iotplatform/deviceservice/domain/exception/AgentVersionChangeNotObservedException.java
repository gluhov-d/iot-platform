package com.github.gluhov.iotplatform.deviceservice.domain.exception;

/** Запись шага пока не наблюдается; это не доказательство отказа команды. */
public class AgentVersionChangeNotObservedException extends RuntimeException {
    private final String deviceId;
    private final String stepId;

    public AgentVersionChangeNotObservedException(String deviceId, String stepId) {
        super("Agent version change not observed for device " + deviceId + ", step " + stepId);
        this.deviceId = deviceId;
        this.stepId = stepId;
    }

    public String getDeviceId() { return deviceId; }
    public String getStepId() { return stepId; }
}
