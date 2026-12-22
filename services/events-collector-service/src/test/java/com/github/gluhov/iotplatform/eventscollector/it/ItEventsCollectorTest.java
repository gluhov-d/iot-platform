package com.github.gluhov.iotplatform.eventscollector.it;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import com.github.gluhov.iotplatform.events.avro.DeviceEvent;
import com.github.gluhov.iotplatform.events.avro.DeviceInfo;
import com.github.gluhov.iotplatform.events.avro.DeviceStatus;
import com.github.gluhov.iotplatform.events.avro.DeviceUpsertEventType;
import com.github.gluhov.iotplatform.events.avro.DeviceSnapshot;
import com.github.gluhov.iotplatform.events.avro.SensorSnapshot;
import com.github.gluhov.iotplatform.events.avro.SensorStatus;
import com.github.gluhov.iotplatform.eventscollector.domain.service.DeviceFingerprint;
import com.github.gluhov.iotplatform.eventscollector.adapter.out.kafka.DeviceInfoPublishException;
import com.github.gluhov.iotplatform.eventscollector.domain.model.BatchResult;
import com.github.gluhov.iotplatform.eventscollector.domain.port.in.PublishOutboxUseCase;
import com.github.gluhov.iotplatform.eventscollector.domain.port.out.DeviceInfoPublisher;
import com.github.gluhov.iotplatform.eventscollector.domain.port.out.OutboxRepository;
import com.github.gluhov.iotplatform.eventscollector.domain.port.out.PublishedDeviceStore;
import com.github.gluhov.iotplatform.eventscollector.domain.service.DeviceSnapshotJson;
import com.github.gluhov.iotplatform.eventscollector.domain.service.OutboxPublishingService;
import com.github.gluhov.iotplatform.eventscollector.support.LogCapture;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

import static com.github.gluhov.iotplatform.eventscollector.adapter.out.redis.RedisLeaseService.LEASE_KEY;
import static com.github.gluhov.iotplatform.eventscollector.adapter.out.redis.RedisPublishedDeviceStore.PUBLISHED_KEY;
import static com.github.gluhov.iotplatform.eventscollector.adapter.out.redis.RedisPublishedDeviceStore.FINGERPRINT_KEY;
import static com.github.gluhov.iotplatform.eventscollector.adapter.out.redis.RedisPublishedDeviceStore.SNAPSHOT_AT_KEY;
import static com.github.gluhov.iotplatform.eventscollector.data.TestData.event;
import static com.github.gluhov.iotplatform.eventscollector.data.TestData.snapshot;
import static com.github.gluhov.iotplatform.eventscollector.config.SchemaRegistryTestContainerConfig.schemaRegistryUrl;
import static com.github.gluhov.iotplatform.eventscollector.data.TestData.EVENT_TYPE;
import static com.github.gluhov.iotplatform.eventscollector.data.TestData.eventWithSnapshot;
import static com.github.gluhov.iotplatform.eventscollector.data.TestData.unique;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class ItEventsCollectorTest extends AbstractItTest {
    private static final Duration WAIT = Duration.ofSeconds(30);
    private static final String EVENTS_TOPIC = "events";
    private static final String DEVICES_TOPIC = "devices";

    private static KafkaProducer<String, DeviceEvent> producer;
    private static KafkaConsumer<String, DeviceInfo> deviceInfoKafkaConsumer;
    private static final List<ConsumerRecord<String, DeviceInfo>> devicesSeen = new ArrayList<>();

    @Autowired
    private JdbcClient jdbcClient;
    @Autowired
    private StringRedisTemplate redisTemplate;
    @Autowired
    private PublishOutboxUseCase publishOutbox;
    @MockitoSpyBean
    private DeviceInfoPublisher deviceInfoPublisher;
    @MockitoSpyBean
    private com.github.gluhov.iotplatform.eventscollector.domain.port.out.DeviceEventRepository eventRepository;
    @MockitoSpyBean
    private OutboxRepository outboxRepository;
    @MockitoSpyBean
    private PublishedDeviceStore publishedDeviceStore;

    @BeforeAll
    static void createClients() {
        producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class,
                "schema.registry.url", schemaRegistryUrl()));
        deviceInfoKafkaConsumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "devices-it-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class,
                "schema.registry.url", schemaRegistryUrl(),
                "specific.avro.reader", true));
        deviceInfoKafkaConsumer.subscribe(List.of(DEVICES_TOPIC));
    }

    @AfterAll
    static void closeClients() {
        producer.close();
        deviceInfoKafkaConsumer.close();
    }

    @org.springframework.beans.factory.annotation.Value("${spring.kafka.consumer.group-id}")
    private String ingestionGroup;

    @Test
    void givenOrchestratorAudit_whenUnknownDevice_thenHistoryOnlyAndNextTelemetryPublished() throws Exception {
        String device = unique("dev"), audit = unique("audit"), telemetry = unique("evt");
        long now = Instant.now().toEpochMilli();
        var event = DeviceEvent.newBuilder().setEventId(audit).setDeviceId(device).setTimestampMs(now)
                .setSourceSystem("api-orchestrator").setEventType("AGENT_UPDATE_ACCEPTED").setDevice(null).build();
        var ack = producer.send(new ProducerRecord<>(EVENTS_TOPIC, device, event)).get(10, java.util.concurrent.TimeUnit.SECONDS);
        var partition = new org.apache.kafka.common.TopicPartition(EVENTS_TOPIC, ack.partition());
        try (var admin = org.apache.kafka.clients.admin.Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            await().atMost(WAIT).untilAsserted(() -> {
                var offsets = admin.listConsumerGroupOffsets(ingestionGroup).partitionsToOffsetAndMetadata()
                        .get(5, java.util.concurrent.TimeUnit.SECONDS);
                assertThat(offsets).containsKey(partition);
                assertThat(offsets.get(partition).offset()).isGreaterThan(ack.offset());
                assertThat(eventRows(audit)).isOne();
            });
        }
        assertThat(jdbcClient.sql("SELECT device_id, event_type, source_system, device_snapshot FROM device_events FINAL WHERE event_id = :id")
                .param("id", audit).query((rs, row) -> List.of(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4)))
                .single()).containsExactly(device, "AGENT_UPDATE_ACCEPTED", "api-orchestrator", "");
        assertThat(outboxRowCount(audit)).isZero();
        publishOutbox.publishPendingBatch();
        assertThat(publishedDeviceInfo(device)).isEmpty();
        send(telemetry, device, now + 1);
        awaitOutbox(telemetry);
        publishOutbox.publishPendingBatch();
        await().atMost(WAIT).untilAsserted(() -> assertThat(publishedDeviceInfo(device))
                .extracting(DeviceInfo::getEventId).containsExactly(telemetry));
    }

    @Test
    void givenAudit_whenHistoryInsertBlocked_thenOffsetRemainsUncommittedUntilInsert() throws Exception {
        String device = unique("dev"), audit = unique("audit");
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        doAnswer(call -> {
            var row = (com.github.gluhov.iotplatform.eventscollector.domain.model.DeviceEventRecord) call.getArgument(0);
            if (audit.equals(row.eventId())) {
                entered.countDown();
                if (!release.await(20, java.util.concurrent.TimeUnit.SECONDS)) throw new IllegalStateException("history barrier timed out");
            }
            return call.callRealMethod();
        }).when(eventRepository).insert(any());
        try {
            var event = DeviceEvent.newBuilder().setEventId(audit).setDeviceId(device).setTimestampMs(Instant.now().toEpochMilli())
                    .setSourceSystem("api-orchestrator").setEventType("AGENT_UPDATE_ACCEPTED").setDevice(null).build();
            var ack = producer.send(new ProducerRecord<>(EVENTS_TOPIC, device, event)).get(10, java.util.concurrent.TimeUnit.SECONDS);
            assertThat(entered.await(15, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            var partition = new org.apache.kafka.common.TopicPartition(EVENTS_TOPIC, ack.partition());
            try (var admin = org.apache.kafka.clients.admin.Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
                var offsets = admin.listConsumerGroupOffsets(ingestionGroup).partitionsToOffsetAndMetadata()
                        .get(5, java.util.concurrent.TimeUnit.SECONDS);
                assertThat(offsets.get(partition) == null || offsets.get(partition).offset() <= ack.offset()).isTrue();
                assertThat(eventRows(audit)).isZero();
                release.countDown();
                await().atMost(WAIT).untilAsserted(() -> {
                    assertThat(eventRows(audit)).isOne();
                    var committed = admin.listConsumerGroupOffsets(ingestionGroup).partitionsToOffsetAndMetadata()
                            .get(5, java.util.concurrent.TimeUnit.SECONDS);
                    assertThat(committed.get(partition).offset()).isGreaterThan(ack.offset());
                });
            }
        } finally {
            release.countDown();
        }
    }

    @Test
    @DisplayName("Send event then row in device_events and initial outbox record")
    void givenEvent_whenIngest_thenStoredWithInitialOutbox() {
        String eventId = unique("evt");
        String deviceId = unique("dev");
        long timestampMs = Instant.now().toEpochMilli();

        send(eventId, deviceId, timestampMs);

        await().atMost(WAIT).untilAsserted(() -> assertThat(eventRows(eventId)).isEqualTo(1));
        assertThat(outboxRow(eventId))
                .containsEntry("device_id", deviceId)
                .containsEntry("status", "NEW")
                .containsEntry("state_version", 1L)
                .containsEntry("attempts", 0L)
                .containsEntry("source_timestamp_ms", timestampMs);
    }

    @Test
    @DisplayName("Send event with device snapshot then snapshot stored in device_events and outbox")
    void givenEventWithSnapshot_whenIngest_thenSnapshotStoredInEventsAndOutbox() {
        String eventId = unique("evt");
        String deviceId = unique("dev");
        DeviceEvent event = eventWithSnapshot(eventId, deviceId, Instant.now().toEpochMilli(), DeviceStatus.ACTIVE);

        send(event);
        awaitOutbox(eventId);

        String stored = jdbcClient.sql("SELECT device_snapshot FROM device_events FINAL WHERE event_id = :id")
                .param("id", eventId).query(String.class).single();
        assertThat(DeviceSnapshotJson.fromJson(stored)).isEqualTo(event.getDevice());
        assertThat(jdbcClient.sql("SELECT source_system FROM device_events FINAL WHERE event_id = :id")
                .param("id", eventId).query(String.class).single()).isEqualTo("gateway-7");
        assertThat(jdbcClient.sql("SELECT concat(device_name, '|', os_name, '|', os_version, '|', firmware_version)"
                        + " FROM device_events FINAL WHERE event_id = :id")
                .param("id", eventId).query(String.class).single())
                .as("device data in separate columns")
                .isEqualTo("Thermostat " + deviceId + "|Linux|6.1|1.4.2");
        assertThat(jdbcClient.sql("SELECT device_snapshot FROM device_outbox FINAL WHERE event_id = :id")
                .param("id", eventId).query(String.class).single()).as("outbox carries the same snapshot").isEqualTo(stored);
        assertThat(jdbcClient.sql("SELECT device_snapshot_schema FROM device_outbox FINAL WHERE event_id = :id")
                .param("id", eventId).query(String.class).single()).as("writer schema stored with the snapshot")
                .isEqualTo(DeviceSnapshotJson.writerSchema());
    }

    @Test
    @DisplayName("Publish outbox then DeviceInfo in devices, SENT version and lease released")
    void givenNewDevice_whenPublish_thenDeviceInfoSentAndSecondEventSkipped() {
        String eventId = unique("evt");
        String deviceId = unique("dev");
        long timestampMs = Instant.now().toEpochMilli();

        send(eventId, deviceId, timestampMs);

        awaitOutbox(eventId);

        BatchResult result = publishOutbox.publishPendingBatch();

        assertThat(result.leaseAcquired()).isTrue();
        assertThat(outboxRow(eventId))
                .containsEntry("status", "SENT")
                .containsEntry("state_version", 2L);
        assertThat(redisTemplate.opsForSet().isMember(PUBLISHED_KEY, deviceId)).isTrue();
        await().atMost(WAIT).untilAsserted(() -> assertThat(publishedDeviceInfo(deviceId)).isNotEmpty());
        DeviceInfo created = publishedDeviceInfo(deviceId).getFirst();
        assertThat(created.getEventType()).isEqualTo(DeviceUpsertEventType.CREATED);
        assertThat(created.getEventId()).as("idempotency key = outbox event id").isEqualTo(eventId);
        assertThat(created.getEventTimeMs()).isEqualTo(timestampMs);
        assertThat(redisTemplate.hasKey(LEASE_KEY)).as("lease released").isFalse();
        assertThat(auditTrail(eventId)).containsExactly("PUBLISHED/1/it");
        // Сквозной трейс: DeviceInfo отправлен в том же трейсе, в котором событие было принято
        String ingestionTraceId = String.valueOf(outboxRow(eventId).get("trace_id"));
        assertThat(ingestionTraceId).hasSize(32);
        assertThat(publishedTraceIds(deviceId)).containsExactly(ingestionTraceId);

        // Второе событие того же устройства: публикации нет, только версия SENT
        String secondEventId = unique("evt");
        send(secondEventId, deviceId, Instant.now().toEpochMilli());
        awaitOutbox(secondEventId);
        publishOutbox.publishPendingBatch();

        assertThat(outboxRow(secondEventId)).containsEntry("status", "SENT");
        assertThat(auditTrail(secondEventId)).containsExactly("SKIPPED/1/it");
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(publishedDeviceInfo(deviceId)).hasSize(1));
    }

    @Test
    @DisplayName("Known device sends snapshot then UPDATED with the model, DELETED status then DELETED")
    void givenKnownDeviceSnapshots_whenPublish_thenUpdatedAndDeleted() {
        String deviceId = unique("dev");
        String created = unique("evt");
        String updated = unique("evt");
        String deleted = unique("evt");
        long t0 = Instant.now().toEpochMilli();

        // По одной пачке на событие: порядок в пачке задаёт created_at, у соседних событий он может совпасть
        send(eventWithSnapshot(created, deviceId, t0, DeviceStatus.ACTIVE));
        awaitOutbox(created);
        publishOutbox.publishPendingBatch();
        send(eventWithSnapshot(updated, deviceId, t0 + 1, DeviceStatus.MAINTENANCE));
        awaitOutbox(updated);
        publishOutbox.publishPendingBatch();
        send(eventWithSnapshot(deleted, deviceId, t0 + 2, DeviceStatus.DELETED));
        awaitOutbox(deleted);
        publishOutbox.publishPendingBatch();

        await().atMost(WAIT).untilAsserted(() -> assertThat(publishedDeviceInfo(deviceId)).hasSize(3));
        List<DeviceInfo> published = publishedDeviceInfo(deviceId);
        assertThat(published).extracting(DeviceInfo::getEventType).containsExactly(
                DeviceUpsertEventType.CREATED, DeviceUpsertEventType.UPDATED, DeviceUpsertEventType.DELETED);
        assertThat(published).extracting(DeviceInfo::getEventId).containsExactly(created, updated, deleted);
        assertThat(published.get(1).getDevice().getStatus()).isEqualTo(DeviceStatus.MAINTENANCE);
        assertThat(published.get(1).getDevice().getSensors()).hasSize(1);
        assertThat(auditTrail(updated)).containsExactly("PUBLISHED/1/it");
    }

    @Test
    @DisplayName("Redeliver same eventId after publish then duplicate collapses and SENT kept")
    void givenRedeliveredEvent_whenIngest_thenDuplicateCollapsesAndSentKept() {
        String eventId = unique("evt");
        String deviceId = unique("dev");
        long timestampMs = Instant.now().toEpochMilli();

        send(eventId, deviceId, timestampMs);
        awaitOutbox(eventId);
        publishOutbox.publishPendingBatch();
        assertThat(outboxRow(eventId)).containsEntry("status", "SENT");

        // Маркер с тем же ключом попадает в тот же раздел и обрабатывается строго после повтора
        send(eventId, deviceId, timestampMs);
        String marker = unique("evt");
        send(marker, deviceId, timestampMs + 1);
        awaitOutbox(marker);

        assertThat(eventRows(eventId)).as("FINAL collapses the duplicate").isEqualTo(1);
        assertThat(outboxRow(eventId))
                .as("redelivered v1 NEW loses to v2 SENT")
                .containsEntry("status", "SENT")
                .containsEntry("state_version", 2L);
    }

    @Test
    @DisplayName("Publish fails then FAILED with attempts +1, retry succeeds, max attempts stop selection")
    void givenPublishFailure_whenRetry_thenSentOrStopsAfterMaxAttempts() {
        String retriedEvent = unique("evt");
        String retriedDevice = unique("dev");
        doThrow(new DeviceInfoPublishException("broker unavailable", null))
                .doCallRealMethod()
                .when(deviceInfoPublisher).publish(forDevice(retriedDevice));

        send(retriedEvent, retriedDevice, Instant.now().toEpochMilli());
        awaitOutbox(retriedEvent);

        publishOutbox.publishPendingBatch();

        assertThat(outboxRow(retriedEvent))
                .containsEntry("status", "FAILED")
                .containsEntry("attempts", 1L)
                .containsEntry("state_version", 2L);
        assertThat(String.valueOf(outboxRow(retriedEvent).get("last_error"))).contains("broker unavailable");
        assertThat(redisTemplate.opsForSet().isMember(PUBLISHED_KEY, retriedDevice)).isFalse();

        publishOutbox.publishPendingBatch();

        assertThat(outboxRow(retriedEvent))
                .containsEntry("status", "SENT")
                .containsEntry("attempts", 1L)
                .containsEntry("state_version", 3L);
        await().atMost(WAIT).untilAsserted(() -> assertThat(publishedDeviceInfo(retriedDevice)).hasSize(1));
        assertThat(auditTrail(retriedEvent)).containsExactly("FAILED/1/it", "PUBLISHED/2/it");

        // Постоянная ошибка: после OUTBOX_MAX_ATTEMPTS (3 в тестах) запись больше не выбирается
        String brokenEvent = unique("evt");
        String brokenDevice = unique("dev");
        doThrow(new DeviceInfoPublishException("still broken", null))
                .when(deviceInfoPublisher).publish(forDevice(brokenDevice));
        send(brokenEvent, brokenDevice, Instant.now().toEpochMilli());
        awaitOutbox(brokenEvent);

        for (int i = 0; i < 5; i++) {
            publishOutbox.publishPendingBatch();
        }
        assertThat(outboxRow(brokenEvent))
                .containsEntry("status", "FAILED")
                .containsEntry("attempts", 3L)
                .containsEntry("state_version", 4L);
        assertThat(auditTrail(brokenEvent)).containsExactly("FAILED/1/it", "FAILED/2/it", "FAILED/3/it");
    }

    private static void send(String eventId, String deviceId, long timestampMs) {
        send(DeviceEvent.newBuilder()
                .setEventId(eventId)
                .setDeviceId(deviceId)
                .setTimestampMs(timestampMs)
                .setEventType(EVENT_TYPE)
                .build());
    }

    private static void send(DeviceEvent event) {
        try {
            producer.send(new ProducerRecord<>(EVENTS_TOPIC, event.getDeviceId(), event)).get();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private void awaitOutbox(String eventId) {
        await().atMost(WAIT).untilAsserted(() -> assertThat(outboxRowCount(eventId)).isEqualTo(1));
    }

    private long eventRows(String eventId) {
        return jdbcClient.sql("SELECT count() FROM device_events FINAL WHERE event_id = :id")
                .param("id", eventId).query(Long.class).single();
    }

    private long outboxRowCount(String eventId) {
        return jdbcClient.sql("SELECT count() FROM device_outbox FINAL WHERE event_id = :id")
                .param("id", eventId).query(Long.class).single();
    }

    private Map<String, Object> outboxRow(String eventId) {
        return jdbcClient.sql("""
                        SELECT device_id, source_timestamp_ms, toString(status) AS status,
                               toInt64(state_version) AS state_version, toInt64(attempts) AS attempts, last_error, trace_id
                        FROM device_outbox FINAL WHERE event_id = :id
                        """)
                .param("id", eventId)
                .query((rs, rowNum) -> Map.<String, Object>of(
                        "device_id", rs.getString("device_id"),
                        "source_timestamp_ms", rs.getLong("source_timestamp_ms"),
                        "state_version", rs.getLong("state_version"),
                        "status", rs.getString("status"),
                        "attempts", rs.getLong("attempts"),
                        "last_error", rs.getString("last_error"),
                        "trace_id", rs.getString("trace_id")))
                .single();
    }

    @Test
    @DisplayName("Lease TTL expires during findPending and another instance takes it then nothing published or written")
    void givenLeaseExpiredDuringSelection_whenPublish_thenNothingPublishedOrWritten() {
        String eventId = unique("evt");
        String deviceId = unique("dev");
        String otherOwner = "other-instance-token";
        send(eventId, deviceId, Instant.now().toEpochMilli());
        awaitOutbox(eventId);
        // Выборка длится дольше TTL: аренда истекает в Redis, и ее получает другой экземпляр
        doAnswer(call -> {
            redisTemplate.expire(LEASE_KEY, Duration.ofMillis(1));
            await().atMost(Duration.ofSeconds(2)).until(() -> !redisTemplate.hasKey(LEASE_KEY));
            redisTemplate.opsForValue().setIfAbsent(LEASE_KEY, otherOwner, Duration.ofSeconds(30));
            return call.callRealMethod();
        }).when(outboxRepository).findPending(anyInt(), anyInt());

        try {
            BatchResult result = publishOutbox.publishPendingBatch();

            assertThat(result.leaseLost()).isTrue();
            assertThat(result.published()).isZero();
            verify(deviceInfoPublisher, never()).publish(forDevice(deviceId));
            assertThat(outboxRow(eventId)).as("no new outbox version")
                    .containsEntry("status", "NEW")
                    .containsEntry("state_version", 1L);
            assertThat(auditTrail(eventId)).isEmpty();
            assertThat(redisTemplate.opsForValue().get(LEASE_KEY)).as("new owner's lease kept").isEqualTo(otherOwner);
        } finally {
            redisTemplate.delete(LEASE_KEY);
        }
    }

    @Test
    @DisplayName("Redis fails during publish then error log has event fields and ingestion traceId, ERROR audited")
    void givenRedisFailure_whenPublish_thenErrorLogLinkedToEventAndIngestionTrace() {
        String eventId = unique("evt");
        String deviceId = unique("dev");
        doThrow(new RedisConnectionFailureException("redis unavailable"))
                .when(publishedDeviceStore).isPublished(deviceId);
        send(eventId, deviceId, Instant.now().toEpochMilli());
        awaitOutbox(eventId);
        String ingestionTraceId = String.valueOf(outboxRow(eventId).get("trace_id"));

        BatchResult result;
        ILoggingEvent error;
        try (LogCapture logs = LogCapture.of(OutboxPublishingService.class)) {
            result = publishOutbox.publishPendingBatch();
            error = logs.single(Level.ERROR, "Outbox record not processed, will be selected again");
        }

        assertThat(result.errors()).isEqualTo(1);
        // По журналу находится запись outbox и трейс ее приема
        assertThat(error.getMDCPropertyMap())
                .containsEntry("eventId", eventId)
                .containsEntry("deviceId", deviceId)
                .containsEntry("traceId", ingestionTraceId)
                .containsEntry("status", "ERROR")
                .containsEntry("errorClass", RedisConnectionFailureException.class.getName())
                .containsEntry("errorMessage", "redis unavailable");
        assertThat(auditTrail(eventId)).containsExactly("ERROR/1/it");
        assertThat(outboxRow(eventId)).containsEntry("status", "NEW").containsEntry("state_version", 1L);
    }

    @Test
    @DisplayName("Snapshots with the same device data are published once, a change of the data is published again")
    void givenSnapshotsOfSameDevice_whenPublish_thenOnlyChangedDataPublished() {
        String deviceId = unique("dev");
        long t0 = Instant.now().toEpochMilli();
        DeviceSnapshot first = snapshot(deviceId, DeviceStatus.ACTIVE);
        // Те же данные устройства: новые время активности и показания сенсора
        DeviceSnapshot sameData = DeviceSnapshot.newBuilder(first)
                .setLastSeenAtMs(t0 + 500)
                .setSensors(List.of(SensorSnapshot.newBuilder().setSensorId("t1").setSensorType("temperature")
                        .setUnit("C").setValue("29.9").setMeasuredAtMs(t0 + 500).setStatus(SensorStatus.WARNING).build()))
                .build();
        DeviceSnapshot newOs = DeviceSnapshot.newBuilder(sameData).setOsVersion("6.2").build();
        String e1 = unique("evt");
        String e2 = unique("evt");
        String e3 = unique("evt");
        String e4 = unique("evt");

        publishSnapshotEvent(e1, deviceId, t0, first);
        publishSnapshotEvent(e2, deviceId, t0 + 1, sameData);
        publishSnapshotEvent(e3, deviceId, t0 + 2, newOs);
        publishSnapshotEvent(e4, deviceId, t0 + 3, newOs);

        await().atMost(WAIT).untilAsserted(() -> assertThat(publishedDeviceInfo(deviceId)).hasSize(2));
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(publishedDeviceInfo(deviceId)).hasSize(2));
        List<DeviceInfo> published = publishedDeviceInfo(deviceId);
        assertThat(published).extracting(DeviceInfo::getEventId).containsExactly(e1, e3);
        assertThat(published).extracting(DeviceInfo::getEventType)
                .containsExactly(DeviceUpsertEventType.CREATED, DeviceUpsertEventType.UPDATED);
        assertThat(published.get(1).getDevice().getOsVersion()).isEqualTo("6.2");
        assertThat(auditTrail(e2)).containsExactly("SKIPPED/1/it");
        assertThat(auditTrail(e4)).containsExactly("SKIPPED/1/it");
        assertThat(redisTemplate.opsForHash().get(FINGERPRINT_KEY, deviceId)).isEqualTo(DeviceFingerprint.of(newOs));
    }

    @Test
    @DisplayName("Kafka does not acknowledge then fingerprint is not stored and the same data is published on retry")
    void givenKafkaFailure_whenPublish_thenFingerprintStoredOnlyAfterSuccessfulRetry() {
        String deviceId = unique("dev");
        long t0 = Instant.now().toEpochMilli();
        DeviceSnapshot first = snapshot(deviceId, DeviceStatus.ACTIVE);
        DeviceSnapshot changed = DeviceSnapshot.newBuilder(first).setFirmwareVersion("1.5.0").build();
        publishSnapshotEvent(unique("evt"), deviceId, t0, first);
        String failing = unique("evt");
        send(withSnapshot(failing, deviceId, t0 + 1, changed));
        awaitOutbox(failing);
        doThrow(new DeviceInfoPublishException("kafka rejected", null))
                .doCallRealMethod()
                .when(deviceInfoPublisher).publish(forDevice(deviceId));

        publishOutbox.publishPendingBatch();

        assertThat(outboxRow(failing)).containsEntry("status", "FAILED");
        assertThat(redisTemplate.opsForHash().get(FINGERPRINT_KEY, deviceId))
                .as("fingerprint of the data that was NOT delivered must not be stored")
                .isEqualTo(DeviceFingerprint.of(first));

        publishOutbox.publishPendingBatch();

        assertThat(outboxRow(failing)).containsEntry("status", "SENT");
        assertThat(redisTemplate.opsForHash().get(FINGERPRINT_KEY, deviceId)).isEqualTo(DeviceFingerprint.of(changed));
    }

    @Test
    @DisplayName("Lease taken over during Kafka send then Redis keeps the new owner's state and no SENT version is written")
    void givenLeaseLostDuringSend_whenPublish_thenRedisKeepsNewOwnerStateAndNoSentVersion() {
        String deviceId = unique("dev");
        String otherOwner = "other-instance-token";
        String newOwnerFingerprint = "fingerprint-saved-by-the-new-owner";
        long t0 = Instant.now().toEpochMilli();
        DeviceSnapshot first = snapshot(deviceId, DeviceStatus.ACTIVE);
        DeviceSnapshot changed = DeviceSnapshot.newBuilder(first).setFirmwareVersion("1.5.0").build();
        publishSnapshotEvent(unique("evt"), deviceId, t0, first);
        String stalled = unique("evt");
        send(withSnapshot(stalled, deviceId, t0 + 1, changed));
        awaitOutbox(stalled);
        // Процесс замер сразу после подтверждения Kafka дольше TTL: аренду взял другой экземпляр
        // и успел сохранить более свежее состояние устройства
        doAnswer(call -> {
            Object result = call.callRealMethod();
            redisTemplate.opsForValue().set(LEASE_KEY, otherOwner, Duration.ofSeconds(30));
            redisTemplate.opsForHash().put(SNAPSHOT_AT_KEY, deviceId, Long.toString(t0 + 100));
            redisTemplate.opsForHash().put(FINGERPRINT_KEY, deviceId, newOwnerFingerprint);
            return result;
        }).when(deviceInfoPublisher).publish(forDevice(deviceId));

        try {
            BatchResult result = publishOutbox.publishPendingBatch();

            assertThat(result.leaseLost()).isTrue();
            assertThat(result.published()).isZero();
            // Kafka подтвердила отправку (at-least-once), но Redis и outbox старый процесс уже не меняет
            await().atMost(WAIT).untilAsserted(() ->
                    assertThat(publishedDeviceInfo(deviceId)).extracting(DeviceInfo::getEventId).contains(stalled));
            assertThat(redisTemplate.opsForHash().get(SNAPSHOT_AT_KEY, deviceId))
                    .as("snapshot time of the new owner is not overwritten").isEqualTo(Long.toString(t0 + 100));
            assertThat(redisTemplate.opsForHash().get(FINGERPRINT_KEY, deviceId))
                    .as("fingerprint of the new owner is not overwritten").isEqualTo(newOwnerFingerprint);
            assertThat(redisTemplate.opsForSet().isMember(PUBLISHED_KEY, deviceId)).isTrue();
            assertThat(redisTemplate.opsForValue().get(LEASE_KEY)).as("new owner's lease kept").isEqualTo(otherOwner);
            assertThat(outboxRow(stalled)).as("no new outbox version")
                    .containsEntry("status", "NEW").containsEntry("state_version", 1L);
            assertThat(auditTrail(stalled)).isEmpty();
        } finally {
            redisTemplate.delete(LEASE_KEY);
        }
    }

    private void publishSnapshotEvent(String eventId, String deviceId, long timestampMs, DeviceSnapshot snapshot) {
        send(withSnapshot(eventId, deviceId, timestampMs, snapshot));
        awaitOutbox(eventId);
        // По одной пачке на событие: порядок в пачке задаёт created_at, у соседних событий он может совпасть
        publishOutbox.publishPendingBatch();
    }

    private static DeviceEvent withSnapshot(String eventId, String deviceId, long timestampMs, DeviceSnapshot snapshot) {
        DeviceEvent event = event(eventId, deviceId, timestampMs);
        event.setEventType("DEVICE_STATE");
        event.setDevice(snapshot);
        return event;
    }

    // Попытки публикации события из аудита: "исход/номер попытки/экземпляр" в порядке времени
    private List<String> auditTrail(String eventId) {
        return jdbcClient.sql("""
                        SELECT concat(toString(outcome), '/', toString(attempt), '/', instance_id)
                        FROM device_publication_audit WHERE event_id = :id
                        ORDER BY occurred_at, attempt
                        """)
                .param("id", eventId)
                .query(String.class)
                .list();
    }

    private static DeviceInfo forDevice(String deviceId) {
        return argThat(info -> info != null && deviceId.equals(info.getDeviceId()));
    }

    private static List<DeviceInfo> publishedDeviceInfo(String deviceId) {
        deviceInfoKafkaConsumer.poll(Duration.ofMillis(500)).forEach(devicesSeen::add);
        return devicesSeen.stream()
                .filter(record -> deviceId.equals(record.key()))
                .map(ConsumerRecord::value)
                .toList();
    }

    // traceId из заголовка traceparent сообщений устройства в devices (его добавляет KafkaTemplate)
    private static List<String> publishedTraceIds(String deviceId) {
        publishedDeviceInfo(deviceId);
        return devicesSeen.stream()
                .filter(record -> deviceId.equals(record.key()))
                .map(record -> record.headers().lastHeader("traceparent"))
                .filter(Objects::nonNull)
                .map(header -> new String(header.value(), StandardCharsets.UTF_8).split("-")[1])
                .toList();
    }
}