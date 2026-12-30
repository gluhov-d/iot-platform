package com.github.gluhov.iotplatform.devicecollector.it;

import com.github.gluhov.iotplatform.devicecollector.data.TestData;
import com.github.gluhov.iotplatform.events.avro.OperationType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.sql.DriverManager;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ItAgentChangeRoutingTest extends AbstractItTest {
    @Autowired
    private StringRedisTemplate redis;

    @BeforeAll
    static void proxyReady() { ensureProxyReady(); }

    @Test
    void givenAgentChange_whenCommittedAndRolledBack_thenJournalAndPrimaryStayConsistent() throws Exception {
        for (int shard = 0; shard < 2; shard++) verifyJournal(shard);
        verifyJournalReaderBoundary();
    }

    @Test
    void givenSetAndRestore_whenConsumed_thenJournalAndDesiredVersionAreApplied() throws Exception {
        String id = deviceOnShard(0);
        String operation = UUID.randomUUID().toString();
        String setStep = UUID.randomUUID().toString();
        String restoreStep = UUID.randomUUID().toString();
        seedDevice(id, "1.0", "seed");

        awaitCommitted(send(id, agentChange(id, operation, setStep, "SET", "2.0"), null));
        assertThat(onShard(shardIndexOf(id), "SELECT desired_agent_version || '|' || last_agent_operation_id "
                + "FROM devices WHERE device_id='" + id + "'")).isEqualTo("2.0|" + operation);
        assertThat(onShard(0, "SELECT router_id FROM device_agent_changes WHERE device_id='" + id + "' AND step_id='" + setStep + "'"))
                .isEqualTo("router-42");
        assertThat(onShard(shardIndexOf(id), "SELECT old_version || '|' || new_version || '|' || result "
                + "FROM device_agent_changes WHERE device_id='" + id + "' AND step_id='" + setStep + "'"))
                .isEqualTo("1.0|2.0|APPLIED");

        awaitCommitted(send(id, agentChange(id, operation, restoreStep, "RESTORE", null), null));
        assertThat(onShard(0, "SELECT desired_agent_version, last_agent_operation_id IS NULL, firmware_version "
                + "FROM devices WHERE device_id='" + id + "'")).isEqualTo("1.0|t|fw-7");
        assertThat(onShard(shardIndexOf(id), "SELECT old_version || '|' || new_version || '|' || result "
                + "FROM device_agent_changes WHERE device_id='" + id + "' AND step_id='" + restoreStep + "'"))
                .isEqualTo("2.0|1.0|APPLIED");
    }

    @Test
    void givenDuplicateSet_whenConsumed_thenAppliedOnce() throws Exception {
        String id = deviceOnShard(1);
        String operation = UUID.randomUUID().toString();
        String step = UUID.randomUUID().toString();
        seedDevice(id, "1.0", "seed");
        var message = agentChange(id, operation, step, "SET", "2.0");
        send(id, message, null);
        var repeated = send(id, message, null);
        awaitCommitted(repeated);

        assertThat(onShard(shardIndexOf(id), "SELECT desired_agent_version FROM devices WHERE device_id='" + id + "'"))
                .isEqualTo("2.0");
        assertThat(onShard(shardIndexOf(id), "SELECT count(*) FROM device_agent_changes WHERE device_id='" + id
                + "' AND step_id='" + step + "' AND result='APPLIED'" )).isEqualTo("1");
    }

    @Test
    void givenAbaOwnerChange_whenRestoreConsumed_thenNewOwnerIsPreserved() throws Exception {
        String id = deviceOnShard(0);
        String originalOperation = UUID.randomUUID().toString();
        String setStep = UUID.randomUUID().toString();
        String restoreStep = UUID.randomUUID().toString();
        seedDevice(id, "1.0", "seed");
        awaitCommitted(send(id, agentChange(id, originalOperation, setStep, "SET", "2.0"), null));
        try (var connection = DriverManager.getConnection(proxyUrl(), PROXY_USER, PROXY_PASSWORD);
             var statement = connection.createStatement()) {
            statement.executeUpdate("UPDATE devices SET desired_agent_version='9.0', last_agent_operation_id='other-op' WHERE device_id='" + id + "'");
            statement.executeUpdate("UPDATE devices SET desired_agent_version='2.0' WHERE device_id='" + id + "'");
        }
        awaitCommitted(send(id, agentChange(id, originalOperation, restoreStep, "RESTORE", null), null));
        assertThat(onShard(shardIndexOf(id), "SELECT desired_agent_version || '|' || last_agent_operation_id FROM devices WHERE device_id='" + id + "'"))
                .isEqualTo("2.0|other-op");
        assertThat(onShard(shardIndexOf(id), "SELECT result || '|' || reason FROM device_agent_changes WHERE device_id='" + id
                + "' AND step_id='" + restoreStep + "'" )).isEqualTo("REJECTED|VERSION_OWNER_CHANGED");
    }

    @Test
    void givenRestoreOfNullOldVersion_whenConsumed_thenNullDesiredVersionIsRestored() throws Exception {
        String id = deviceOnShard(1);
        String operation = UUID.randomUUID().toString();
        String setStep = UUID.randomUUID().toString();
        String restoreStep = UUID.randomUUID().toString();
        seedDeviceWithVersion(id, null, null);
        awaitCommitted(send(id, agentChange(id, operation, setStep, "SET", "2.0"), null));
        assertThat(onShard(shardIndexOf(id), "SELECT desired_agent_version || '|' || last_agent_operation_id FROM devices WHERE device_id='" + id + "'"))
                .isEqualTo("2.0|" + operation);
        assertThat(onShard(shardIndexOf(id), "SELECT coalesce(old_version, 'NULL') || '|' || new_version || '|' || result FROM device_agent_changes WHERE device_id='" + id
                + "' AND step_id='" + setStep + "'" )).isEqualTo("NULL|2.0|APPLIED");
        awaitCommitted(send(id, agentChange(id, operation, restoreStep, "RESTORE", null), null));
        assertThat(onShard(shardIndexOf(id), "SELECT coalesce(desired_agent_version, 'NULL') || '|' || (last_agent_operation_id IS NULL) || '|' || firmware_version FROM devices WHERE device_id='" + id + "'"))
                .isEqualTo("NULL|true|fw-7");
        assertThat(onShard(shardIndexOf(id), "SELECT old_version || '|' || coalesce(new_version, 'NULL') || '|' || result || '|' || router_id FROM device_agent_changes WHERE device_id='" + id
                + "' AND step_id='" + restoreStep + "'" )).isEqualTo("2.0|NULL|APPLIED|router-42");
    }

    @Test
    void givenDuplicateRestore_whenConsumed_thenAppliedOnce() throws Exception {
        String id = deviceOnShard(0);
        String operation = UUID.randomUUID().toString();
        String setStep = UUID.randomUUID().toString();
        String restoreStep = UUID.randomUUID().toString();
        seedDevice(id, "1.0", "seed");
        awaitCommitted(send(id, agentChange(id, operation, setStep, "SET", "2.0"), null));
        var message = agentChange(id, operation, restoreStep, "RESTORE", null);
        send(id, message, null);
        awaitCommitted(send(id, message, null));

        assertThat(onShard(shardIndexOf(id), "SELECT desired_agent_version || '|' || (last_agent_operation_id IS NULL) FROM devices WHERE device_id='" + id + "'"))
                .isEqualTo("1.0|true");
        assertThat(onShard(shardIndexOf(id), "SELECT count(*) || '|' || min(result) FROM device_agent_changes WHERE device_id='" + id
                + "' AND step_id='" + restoreStep + "'" )).isEqualTo("1|APPLIED");
    }

    @Test
    void givenDeletedDevice_whenAgentChangeConsumed_thenRejectAndKeepTombstone() throws Exception {
        String id = deviceOnShard(1);
        String step = UUID.randomUUID().toString();
        var deleted = send(id, TestData.command(id, "delete-" + step, OperationType.DELETE, java.time.Instant.now()).build(), null);
        awaitCommitted(deleted);
        var command = send(id, agentChange(id, UUID.randomUUID().toString(), step, "SET", "2.0"), null);
        awaitCommitted(command);
        assertThat(onShard(1, "SELECT status, desired_agent_version IS NULL FROM devices WHERE device_id='" + id + "'")).isEqualTo("DELETED|t");
        assertThat(onShard(1, "SELECT result FROM device_agent_changes WHERE device_id='" + id + "' AND step_id='" + step + "'"))
                .isEqualTo("REJECTED");
    }

    @Test
    void givenUnknownOperationWithoutAgentChange_whenConsumed_thenFailedAsUnsupported() throws Exception {
        String id = deviceOnShard(0);
        var message = TestData.command(id, "unknown", OperationType.DELETE, java.time.Instant.now())
                .setOperation(OperationType.UNKNOWN).build();
        var sent = send(id, message, null);
        awaitCommitted(sent);
        assertThat(failedEvent(sent)).isPresent();
    }

    @Test
    void givenInvalidRouterId_whenSetConsumed_thenRejectedWithoutVersionChange() throws Exception {
        String id = deviceOnShard(0);
        String operation = UUID.randomUUID().toString();
        String step = UUID.randomUUID().toString();
        seedDevice(id, "1.0", "seed");
        try (var connection = DriverManager.getConnection(proxyUrl(), PROXY_USER, PROXY_PASSWORD);
             var statement = connection.createStatement()) {
            statement.executeUpdate("UPDATE devices SET attributes='{\"routerId\":\"-bad id\"}'::jsonb WHERE device_id='" + id + "'");
        }
        awaitCommitted(send(id, agentChange(id, operation, step, "SET", "2.0"), null));
        assertThat(onShard(shardIndexOf(id), "SELECT desired_agent_version || '|' || version FROM devices WHERE device_id='" + id + "'"))
                .isEqualTo("1.0|1");
        assertThat(onShard(shardIndexOf(id), "SELECT result || '|' || reason FROM device_agent_changes WHERE device_id='" + id
                + "' AND step_id='" + step + "'")).isEqualTo("REJECTED|ROUTER_ID_INVALID");
    }

    @Test
    void givenWarmCache_whenSetAndRepeatConsumed_thenFloorRaisedForBoth() throws Exception {
        String id = deviceOnShard(0);
        String operation = UUID.randomUUID().toString();
        String step = UUID.randomUUID().toString();
        seedDevice(id, "1.0", "seed");
        String key = "device:cache:v1:" + id;
        String floorKey = "device:floor:v1:" + id;
        redis.opsForHash().putAll(key, Map.of("body", "{\"version\":1}", "version", "1"));
        redis.expire(key, Duration.ofMinutes(10));
        var message = agentChange(id, operation, step, "SET", "2.0");
        awaitCommitted(send(id, message, null));
        assertThat(onShard(shardIndexOf(id), "SELECT version FROM devices WHERE device_id='" + id + "'")).isEqualTo("2");
        assertThat(redis.opsForValue().get(floorKey)).isEqualTo("2");
        assertThat(redis.opsForHash().hasKey(key, "body")).isFalse();
        // повтор после сбоя сброса кэша: порог потерян, повторная доставка поднимает его до версии строки
        redis.delete(floorKey);
        awaitCommitted(send(id, message, null));
        assertThat(redis.opsForValue().get(floorKey)).isEqualTo("2");
    }

    private void verifyJournalReaderBoundary() throws Exception {
        for (int shard = 0; shard < 2; shard++) {
            String id = deviceOnShard(shard);
            String step = UUID.randomUUID().toString();
            try (var writer = DriverManager.getConnection(proxyUrl(), PROXY_USER, PROXY_PASSWORD);
                 var insert = writer.prepareStatement("INSERT INTO device_agent_changes(device_id, step_id, operation_id, result) VALUES (?, ?, ?, 'APPLIED')")) {
                insert.setString(1, id);
                insert.setString(2, step);
                insert.setString(3, "op-" + step);
                assertThat(insert.executeUpdate()).isOne();
            }
            String query = "SELECT operation_id FROM device_agent_changes WHERE device_id='" + id + "' AND step_id='" + step + "'";
            try (var connection = DriverManager.getConnection(journalProxyUrl(), JOURNAL_PROXY_USER, JOURNAL_PROXY_PASSWORD);
                 var statement = connection.createStatement(); var rs = statement.executeQuery(query)) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getString(1)).isEqualTo("op-" + step);
                assertThat(rs.next()).isFalse();
            }
            assertThatThrownBy(() -> {
                try (var connection = DriverManager.getConnection(journalProxyUrl(), JOURNAL_PROXY_USER, JOURNAL_PROXY_PASSWORD);
                     var statement = connection.createStatement()) {
                    statement.executeUpdate("UPDATE device_agent_changes SET result='REJECTED' WHERE device_id='" + id
                            + "' AND step_id='" + step + "'");
                }
            }).isInstanceOf(java.sql.SQLException.class);
            assertThatThrownBy(() -> {
                try (var connection = DriverManager.getConnection(journalProxyUrl(), JOURNAL_PROXY_USER, JOURNAL_PROXY_PASSWORD);
                     var statement = connection.createStatement()) {
                    statement.executeQuery("SELECT count(*) FROM devices WHERE device_id='" + id + "'");
                }
            }).isInstanceOf(java.sql.SQLException.class);
        }
    }

    private static String journalProxyUrl() {
        return proxyUrl().replace("/devices?", "/devices_journal?");
    }

    private static Object agentChange(
            String id, String operationId, String stepId, String action, String target) {
        var schema = com.github.gluhov.iotplatform.events.avro.DeviceInfo.getClassSchema();
        var record = new org.apache.avro.generic.GenericData.Record(schema);
        record.put("deviceId", id);
        record.put("emittedAtMs", System.currentTimeMillis());
        record.put("eventType", new org.apache.avro.generic.GenericData.EnumSymbol(
                schema.getField("eventType").schema(), "SNAPSHOT"));
        record.put("eventId", stepId);
        record.put("eventTimeMs", record.get("emittedAtMs"));
        record.put("device", null);
        record.put("operation", new org.apache.avro.generic.GenericData.EnumSymbol(schema.getField("operation").schema().getTypes().get(1), "UNKNOWN"));
        var changeSchema = schema.getField("agentVersionChange").schema().getTypes().get(1);
        var change = new org.apache.avro.generic.GenericData.Record(changeSchema);
        change.put("operationId", operationId);
        change.put("stepId", stepId);
        change.put("action", new org.apache.avro.generic.GenericData.EnumSymbol(changeSchema.getField("action").schema(), action));
        change.put("targetVersion", target);
        record.put("agentVersionChange", change);
        return record;
    }

    private void seedDevice(String id, String version, String owner) throws Exception {
        seedDeviceWithVersion(id, version, owner);
    }

    private void seedDeviceWithVersion(String id, String desiredVersion, String owner) throws Exception {
        try (var connection = DriverManager.getConnection(proxyUrl(), PROXY_USER, PROXY_PASSWORD);
             var statement = connection.createStatement()) {
            String desired = desiredVersion == null ? "NULL" : "'" + desiredVersion + "'";
            String operation = owner == null ? "NULL" : "'" + owner + "'";
            statement.executeUpdate("INSERT INTO devices(device_id,status,version,desired_agent_version,last_agent_operation_id,seen_count,first_seen_at,last_event_at,last_event_type,managed_at,attributes,firmware_version) "
                    + "VALUES ('" + id + "','ACTIVE',1," + desired + "," + operation + ",1,now(),now(),'CREATED',now(),'{\"routerId\":\"router-42\"}','fw-7')");
        }
    }

    private void verifyJournal(int shard) throws Exception {
        String id = deviceOnShard(shard);
        String step = UUID.randomUUID().toString();
        try (var connection = DriverManager.getConnection(proxyUrl(), PROXY_USER, PROXY_PASSWORD)) {
            connection.setAutoCommit(false);
            try (var statement = connection.createStatement()) {
                statement.executeUpdate("INSERT INTO devices(device_id, status, version, desired_agent_version, last_agent_operation_id, "
                        + "seen_count, first_seen_at, last_event_at, last_event_type) VALUES ('" + id
                        + "', 'ACTIVE', 1, '1.0', 'op-" + step + "', 1, now(), now(), 'CREATED')");
                statement.executeUpdate("INSERT INTO device_agent_changes(device_id, step_id, operation_id, old_version, new_version, result) "
                        + "VALUES ('" + id + "', '" + step + "', 'op-" + step + "', NULL, '1.0', 'APPLIED')");
            }
            connection.commit();
            try (var statement = connection.createStatement(); var rs = statement.executeQuery(
                    "SELECT d.desired_agent_version, j.result FROM devices d JOIN device_agent_changes j USING(device_id) WHERE d.device_id='" + id + "'")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getString(1)).isEqualTo("1.0");
                assertThat(rs.getString(2)).isEqualTo("APPLIED");
            }
            connection.commit();
            try (var statement = connection.createStatement()) {
                statement.executeUpdate("UPDATE devices SET desired_agent_version='2.0' WHERE device_id='" + id + "'");
                assertThat(statement.executeUpdate("UPDATE device_agent_changes SET result='REJECTED' WHERE device_id='"
                        + id + "' AND step_id='" + step + "'")).isEqualTo(1);
            }
            connection.rollback();
            try (var statement = connection.createStatement(); var rs = statement.executeQuery(
                    "SELECT d.desired_agent_version, j.result FROM devices d JOIN device_agent_changes j USING(device_id) WHERE d.device_id='" + id + "'")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getString(1)).isEqualTo("1.0");
                assertThat(rs.getString(2)).isEqualTo("APPLIED");
            }
        }
        assertThat(assertOnlyOnExpectedShard(id)).isEqualTo(shard);
        String query = "SELECT result FROM device_agent_changes WHERE device_id='" + id + "' AND step_id='" + step + "'";
        assertThat(onShard(shard, query)).isEqualTo("APPLIED");
        assertThat(onShard(1 - shard, query)).isEmpty();
    }
}
