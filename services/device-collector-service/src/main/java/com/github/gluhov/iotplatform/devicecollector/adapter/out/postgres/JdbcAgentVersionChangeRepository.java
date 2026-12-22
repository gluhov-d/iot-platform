package com.github.gluhov.iotplatform.devicecollector.adapter.out.postgres;

import com.github.gluhov.iotplatform.devicecollector.domain.model.AgentVersionChange;
import com.github.gluhov.iotplatform.devicecollector.domain.model.AgentVersionChangeResult;
import com.github.gluhov.iotplatform.devicecollector.domain.port.out.AgentVersionChangeRepository;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.sql.Types;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Objects;
import java.util.Optional;

/** Все запросы идут через Proxy с ключом шардирования device_id. */
@Repository
public class JdbcAgentVersionChangeRepository implements AgentVersionChangeRepository {
    private final JdbcClient jdbc;

    public JdbcAgentVersionChangeRepository(JdbcClient jdbc) { this.jdbc = jdbc; }

    @Override
    public Optional<AgentVersionChangeResult> findChange(String deviceId, String stepId) {
        return jdbc.sql("""
                SELECT device_id, step_id, operation_id, result, old_version, new_version, router_id, reason
                FROM device_agent_changes WHERE device_id = :deviceId AND step_id = :stepId
                """)
                .param("deviceId", deviceId, Types.VARCHAR).param("stepId", stepId, Types.VARCHAR)
                .query((rs, row) -> new AgentVersionChangeResult(rs.getString("device_id"), rs.getString("step_id"),
                        rs.getString("operation_id"), rs.getString("result"), rs.getString("old_version"),
                        rs.getString("new_version"), rs.getString("router_id"), rs.getString("reason"))).optional();
    }

    @Override
    public AgentVersionChangeResult apply(AgentVersionChange change) {
        DeviceRow device = jdbc.sql("""
                SELECT desired_agent_version, last_agent_operation_id, deleted_at, managed_at,
                       attributes ->> 'routerId' AS router_id
                FROM devices WHERE device_id = :deviceId FOR UPDATE
                """)
                .param("deviceId", change.deviceId(), Types.VARCHAR)
                .query((rs, row) -> new DeviceRow(rs.getString("desired_agent_version"),
                        rs.getString("last_agent_operation_id"), rs.getObject("deleted_at") != null,
                        rs.getObject("managed_at") == null ? null : rs.getString("router_id"))).optional().orElse(null);
        Optional<AgentVersionChangeResult> prior = findChange(change.deviceId(), change.stepId());
        if (prior.isPresent()) {
            AgentVersionChangeResult result = prior.get();
            if (!result.operationId().equals(change.operationId())) {
                throw new IllegalStateException("stepId already belongs to another operation");
            }
            return result;
        }

        String rejection = device == null ? "DEVICE_NOT_FOUND"
                : device.deleted ? "DEVICE_DELETED"
                : blank(device.routerId) ? "ROUTER_ID_MISSING" : null;
        String oldVersion = device == null ? null : device.desiredVersion;
        String newVersion = change.action() == AgentVersionChange.Action.SET ? change.targetVersion() : null;
        String routerId = device == null ? null : device.routerId;
        if (rejection == null && change.action() == AgentVersionChange.Action.RESTORE) {
            AgentVersionChangeResult set = jdbc.sql("""
                    SELECT old_version, new_version, router_id FROM device_agent_changes
                    WHERE device_id = :deviceId AND operation_id = :operationId AND result = 'APPLIED'
                      AND new_version IS NOT NULL
                    ORDER BY created_at LIMIT 1
                    """)
                    .param("deviceId", change.deviceId(), Types.VARCHAR)
                    .param("operationId", change.operationId(), Types.VARCHAR)
                    .query((rs, row) -> new AgentVersionChangeResult(change.deviceId(), "", change.operationId(),
                            "APPLIED", rs.getString("old_version"), rs.getString("new_version"), rs.getString("router_id"), null))
                    .optional().orElse(null);
            if (set == null || !change.operationId().equals(device.lastOperationId)
                    || !Objects.equals(set.newVersion(), device.desiredVersion)) {
                rejection = "VERSION_OWNER_CHANGED";
            } else {
                oldVersion = device.desiredVersion;
                newVersion = set.oldVersion();
                routerId = set.routerId();
            }
        }
        String result = rejection == null ? "APPLIED" : "REJECTED";
        if (rejection == null) {
            jdbc.sql("""
                    UPDATE devices SET desired_agent_version = :newVersion, last_agent_operation_id = :operationId,
                                       updated_at = now(), version = version + 1
                    WHERE device_id = :deviceId
                    """)
                    .param("newVersion", newVersion, Types.VARCHAR)
                    .param("operationId", change.action() == AgentVersionChange.Action.SET ? change.operationId() : null, Types.VARCHAR)
                    .param("deviceId", change.deviceId(), Types.VARCHAR).update();
        }
        jdbc.sql("""
                INSERT INTO device_agent_changes(device_id, step_id, operation_id, old_version, new_version,
                                                 router_id, result, reason, created_at)
                VALUES (:deviceId, :stepId, :operationId, :oldVersion, :newVersion, :routerId, :result, :reason, :createdAt)
                """)
                .param("deviceId", change.deviceId(), Types.VARCHAR).param("stepId", change.stepId(), Types.VARCHAR)
                .param("operationId", change.operationId(), Types.VARCHAR).param("oldVersion", oldVersion, Types.VARCHAR)
                .param("newVersion", newVersion, Types.VARCHAR).param("routerId", routerId, Types.VARCHAR)
                .param("result", result, Types.VARCHAR).param("reason", rejection, Types.VARCHAR)
                .param("createdAt", OffsetDateTime.ofInstant(change.acceptedAt(), ZoneOffset.UTC), Types.TIMESTAMP_WITH_TIMEZONE)
                .update();
        return findChange(change.deviceId(), change.stepId()).orElseThrow();
    }

    private static boolean blank(String value) { return value == null || value.isBlank(); }
    private record DeviceRow(String desiredVersion, String lastOperationId, boolean deleted, String routerId) {}
}
