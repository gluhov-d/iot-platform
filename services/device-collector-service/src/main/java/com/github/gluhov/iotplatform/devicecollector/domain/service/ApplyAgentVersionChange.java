package com.github.gluhov.iotplatform.devicecollector.domain.service;

import com.github.gluhov.iotplatform.devicecollector.domain.model.AgentVersionChange;
import com.github.gluhov.iotplatform.devicecollector.domain.model.AgentVersionChangeResult;
import com.github.gluhov.iotplatform.devicecollector.domain.port.out.AgentVersionChangeRepository;
import com.github.gluhov.iotplatform.devicecollector.domain.port.out.TransactionRunner;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.Optional;

/** Применяет SET/RESTORE и сохраняет исход атомарно с блокировкой строки устройства. */
@Service
@RequiredArgsConstructor
public class ApplyAgentVersionChange {
    private final AgentVersionChangeRepository repository;
    private final TransactionRunner transactions;

    public AgentVersionChangeResult apply(AgentVersionChange change) {
        return transactions.inTransaction(() -> repository.apply(change));
    }

    /** Журнал читается по ключу шардирования; read-only потребителю не выдаются права записи. */
    public Optional<AgentVersionChangeResult> find(String deviceId, String stepId) {
        return repository.findChange(deviceId, stepId);
    }
}
