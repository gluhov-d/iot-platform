package com.github.gluhov.iotplatform.deviceservice.domain.port.out;

import com.github.gluhov.iotplatform.deviceservice.domain.model.AgentVersionChange;

/** Публикует команду версии агента; возврат означает подтверждение Kafka. */
public interface AgentVersionChangePublisher {
    void publish(AgentVersionChange change);
}
