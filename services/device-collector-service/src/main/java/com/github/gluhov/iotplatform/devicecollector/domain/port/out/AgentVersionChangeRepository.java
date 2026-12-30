package com.github.gluhov.iotplatform.devicecollector.domain.port.out;

import com.github.gluhov.iotplatform.devicecollector.domain.model.AgentVersionChange;
import com.github.gluhov.iotplatform.devicecollector.domain.model.AgentVersionChangeResult;

import java.util.Optional;

/** Доступ к желаемой версии и журналу в пределах шарда device_id. */
public interface AgentVersionChangeRepository {
    Optional<AgentVersionChangeResult> findChange(String deviceId, String stepId);
    AgentVersionChangeResult apply(AgentVersionChange change);
}
