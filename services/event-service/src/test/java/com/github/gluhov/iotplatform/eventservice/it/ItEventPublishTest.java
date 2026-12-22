package com.github.gluhov.iotplatform.eventservice.it;

import com.github.gluhov.iotplatform.events.avro.DeviceEvent;
import com.github.gluhov.iotplatform.eventservice.adapter.out.kafka.KafkaEventPublisher;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.containers.wait.strategy.Wait;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.net.ServerSocket;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers
class ItEventPublishTest {
    private static final String TOPIC = "events";
    private static final Network NETWORK = Network.newNetwork();
    private static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:4.2.0"))
            .withNetwork(NETWORK).withNetworkAliases("kafka").withListener("kafka:19092");
    private static final int REGISTRY_PORT = 8081;
    private static final GenericContainer<?> REGISTRY = new GenericContainer<>("confluentinc/cp-schema-registry:8.2.4")
            .withNetwork(NETWORK).withExposedPorts(REGISTRY_PORT)
            .withNetworkAliases("schema-registry")
            .waitingFor(Wait.forHttp("/subjects").forPort(REGISTRY_PORT).forStatusCode(200))
            .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
            .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:" + REGISTRY_PORT)
            .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://kafka:19092")
            .dependsOn(KAFKA);

    private static KafkaTemplate<String, DeviceEvent> template;
    private static KafkaEventPublisher publisher;
    private static SchemaRegistryClient schemaRegistryClient;

    @BeforeAll
    static void startDependencies() {
        Startables.deepStart(KAFKA, REGISTRY).join();
        var registryUrl = registryUrl();
        schemaRegistryClient = new CachedSchemaRegistryClient(registryUrl, 100);
        var props = new java.util.HashMap<String, Object>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "io.confluent.kafka.serializers.KafkaAvroSerializer");
        props.put("schema.registry.url", registryUrl);
        props.put("auto.register.schemas", false);
        props.put("acks", "all");
        template = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(props));
        publisher = new KafkaEventPublisher(template, TOPIC, Duration.ofSeconds(10));
    }

    @AfterAll
    static void stopDependencies() {
        if (template != null) template.destroy();
        REGISTRY.stop();
        KAFKA.stop();
        NETWORK.close();
    }

    @Test
    void publish_whenBrokerAcknowledges_shouldReturnAckAndPersistDeviceKeyAndEvent() throws Exception {
        var event = event("evt-ack", "device-ack", 1_800_000_000_000L);
        schemaRegistryClient.register("events-value", event.getSchema());
        var acknowledgement = publisher.publish(event);

        assertThat(acknowledgement).isInstanceOf(RecordMetadata.class);
        assertThat(acknowledgement.topic()).isEqualTo(TOPIC);
        assertThat(acknowledgement.offset()).isGreaterThanOrEqualTo(0);
        try (var consumer = consumer()) {
            var record = java.util.stream.StreamSupport.stream(
                            consumer.poll(Duration.ofSeconds(10)).records(TOPIC).spliterator(), false)
                    .filter(value -> "device-ack".equals(value.key())).findFirst().orElseThrow();
            assertThat(record.key()).isEqualTo("device-ack");
            assertThat(record.value()).isEqualTo(event);
        }
    }

    @Test
    void publish_whenKafkaUnavailable_shouldThrowPublishExceptionWithCause() throws Exception {
        int unavailablePort;
        try (var socket = new ServerSocket(0)) {
            unavailablePort = socket.getLocalPort();
        }
        var props = new java.util.HashMap<String, Object>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:" + unavailablePort);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "io.confluent.kafka.serializers.KafkaAvroSerializer");
        props.put("schema.registry.url", registryUrl());
        props.put("auto.register.schemas", false);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 500);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 1_000);
        var failedTemplate = new KafkaTemplate<String, DeviceEvent>(new DefaultKafkaProducerFactory<>(props));
        var failedPublisher = new KafkaEventPublisher(failedTemplate, TOPIC, Duration.ofSeconds(2));
        var expected = assertThatThrownBy(() -> failedPublisher.publish(event("evt-outage", "device-outage", 1_800_000_000_001L)))
                .isInstanceOf(KafkaEventPublisher.PublishException.class)
                .actual();
        assertThat(expected.getCause()).isNotNull();
        assertThat(((KafkaEventPublisher.PublishException) expected).unknownOutcome()).isTrue();
        failedTemplate.destroy();
    }

    private static KafkaConsumer<String, DeviceEvent> consumer() {
        var props = Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "it-event-publish-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "io.confluent.kafka.serializers.KafkaAvroDeserializer",
                "schema.registry.url", registryUrl(),
                "specific.avro.reader", true);
        var consumer = new KafkaConsumer<String, DeviceEvent>(props);
        consumer.subscribe(java.util.List.of(TOPIC));
        return consumer;
    }

    private static String registryUrl() {
        return "http://%s:%d".formatted(REGISTRY.getHost(), REGISTRY.getMappedPort(REGISTRY_PORT));
    }

    private static DeviceEvent event(String eventId, String deviceId, long timestampMs) {
        return DeviceEvent.newBuilder().setEventId(eventId).setDeviceId(deviceId)
                .setTimestampMs(timestampMs).setEventType("IT_TEST")
                .setDevice(null).setSourceSystem("event-service").setPayload("integration-test").build();
    }
}
