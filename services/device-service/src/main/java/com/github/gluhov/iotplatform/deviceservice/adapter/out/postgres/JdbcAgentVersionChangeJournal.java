package com.github.gluhov.iotplatform.deviceservice.adapter.out.postgres;

import com.github.gluhov.iotplatform.deviceservice.domain.exception.ReadModelUnavailableException;
import com.github.gluhov.iotplatform.deviceservice.domain.model.AgentVersionChangeResult;
import com.github.gluhov.iotplatform.deviceservice.domain.port.out.AgentVersionChangeJournal;
import org.springframework.dao.DataAccessException;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.Optional;

/** Читает результат владельца по device_id/step_id; запрос SELECT, без кэша и без полномочий записи. */
@Repository
public class JdbcAgentVersionChangeJournal implements AgentVersionChangeJournal {
    private static final String FIND = """
            SELECT device_id, step_id, operation_id, old_version, router_id, result
            FROM device_agent_changes
            WHERE device_id = :deviceId AND step_id = :stepId
            """;

    private final JdbcClient jdbc;

    public JdbcAgentVersionChangeJournal(@Qualifier("agentJournalJdbcClient") JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public Optional<AgentVersionChangeResult> find(String deviceId, String stepId) {
        try {
            return jdbc.sql(FIND)
                    .param("deviceId", deviceId)
                    .param("stepId", stepId)
                    .query((rs, row) -> new AgentVersionChangeResult(
                            rs.getString("device_id"), rs.getString("step_id"), rs.getString("operation_id"),
                            AgentVersionChangeResult.Result.valueOf(rs.getString("result")),
                            rs.getString("old_version"), rs.getString("router_id")))
                    .optional();
        } catch (DataAccessException e) {
            throw new ReadModelUnavailableException("Чтение первичного журнала device_agent_changes через Proxy", e);
        }
    }
}
