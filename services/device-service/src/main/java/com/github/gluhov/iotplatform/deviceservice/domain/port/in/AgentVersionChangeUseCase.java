package com.github.gluhov.iotplatform.deviceservice.domain.port.in;

import com.github.gluhov.iotplatform.deviceservice.domain.model.AgentVersionChange;
import com.github.gluhov.iotplatform.deviceservice.domain.model.AgentVersionChangeResult;

public interface AgentVersionChangeUseCase {
    AgentVersionChange submit(String deviceId, String stepId, String operationId,
                              AgentVersionChange.Action action, String targetVersion);

    AgentVersionChangeResult find(String deviceId, String stepId);
}
