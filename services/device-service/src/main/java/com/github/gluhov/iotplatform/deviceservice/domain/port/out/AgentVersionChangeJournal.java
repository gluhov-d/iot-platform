package com.github.gluhov.iotplatform.deviceservice.domain.port.out;

import com.github.gluhov.iotplatform.deviceservice.domain.model.AgentVersionChangeResult;

import java.util.Optional;

/** Только чтение подтверждённого исхода владельца по ключу шарда и шага. */
public interface AgentVersionChangeJournal {
    Optional<AgentVersionChangeResult> find(String deviceId, String stepId);
}
