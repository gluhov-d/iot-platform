package com.github.gluhov.iotplatform.eventservice.adapter.out.kafka;

import com.github.gluhov.iotplatform.events.avro.DeviceEvent;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class KafkaEventPublisher {
    private final KafkaTemplate<String, DeviceEvent> kafkaTemplate;
    private final String topic;
    private final Duration publishTimeout;

    public KafkaEventPublisher(
            KafkaTemplate<String, DeviceEvent> kafkaTemplate,
            @Value("${events.topic}") String topic,
            @Value("${events.publish-timeout}") Duration publishTimeout) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
        this.publishTimeout = publishTimeout;
    }

    public RecordMetadata publish(DeviceEvent event) {
        try {
            return kafkaTemplate.send(topic, event.getDeviceId(), event)
                    .get(publishTimeout.toMillis(), TimeUnit.MILLISECONDS).getRecordMetadata();
        } catch (TimeoutException e) {
            throw new PublishException("Timed out waiting for Kafka publish acknowledgement", e, true);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PublishException("Interrupted while waiting for Kafka publish acknowledgement", e, true);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            throw new PublishException("Kafka publish failed", cause, true);
        } catch (org.apache.kafka.common.errors.SerializationException e) {
            // Сериализация до передачи брокеру: только этот исход доказывает отсутствие записи.
            throw new PublishException("Kafka serialization failed", e, false);
        } catch (RuntimeException e) {
            throw new PublishException("Kafka publish failed", e, true);
        }
    }

    public static class PublishException extends RuntimeException {
        private final boolean unknownOutcome;

        public PublishException(String message, Throwable cause, boolean unknownOutcome) {
            super(message, cause);
            this.unknownOutcome = unknownOutcome;
        }

        public boolean unknownOutcome() {
            return unknownOutcome;
        }
    }
}
