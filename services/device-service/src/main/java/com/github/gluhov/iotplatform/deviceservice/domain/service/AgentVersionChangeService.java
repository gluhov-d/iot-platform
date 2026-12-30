package com.github.gluhov.iotplatform.deviceservice.domain.service;

import com.github.gluhov.iotplatform.deviceservice.domain.exception.AgentVersionChangeNotObservedException;
import com.github.gluhov.iotplatform.deviceservice.domain.model.AgentVersionChange;
import com.github.gluhov.iotplatform.deviceservice.domain.model.AgentVersionChangeResult;
import com.github.gluhov.iotplatform.deviceservice.domain.port.in.AgentVersionChangeUseCase;
import com.github.gluhov.iotplatform.deviceservice.domain.port.out.AgentVersionChangeJournal;
import com.github.gluhov.iotplatform.deviceservice.domain.port.out.AgentVersionChangePublisher;
import org.springframework.stereotype.Service;

import java.time.Clock;

/** Посылает SET/RESTORE в Kafka и читает только подтверждённый результат из журнала. */
@Service
public class AgentVersionChangeService implements AgentVersionChangeUseCase {
    private final AgentVersionChangePublisher publisher;
    private final AgentVersionChangeJournal journal;
    private final Clock clock;

    public AgentVersionChangeService(AgentVersionChangePublisher publisher, AgentVersionChangeJournal journal, Clock clock) {
        this.publisher = publisher;
        this.journal = journal;
        this.clock = clock;
    }

    @Override
    public AgentVersionChange submit(String deviceId, String stepId, String operationId,
                                     AgentVersionChange.Action action, String targetVersion) {
        if (action == AgentVersionChange.Action.SET && targetVersion == null) {
            throw new IllegalArgumentException("SET requires targetVersion");
        }
        if (action == AgentVersionChange.Action.RESTORE && targetVersion != null) {
            throw new IllegalArgumentException("RESTORE must obtain its version from the owner journal");
        }
        AgentVersionChange change = new AgentVersionChange(deviceId, operationId, stepId, action, targetVersion,
                clock.instant());
        publisher.publish(change);
        return change;
    }

    @Override
    public AgentVersionChangeResult find(String deviceId, String stepId) {
        return journal.find(deviceId, stepId)
                .orElseThrow(() -> new AgentVersionChangeNotObservedException(deviceId, stepId));
    }
}
