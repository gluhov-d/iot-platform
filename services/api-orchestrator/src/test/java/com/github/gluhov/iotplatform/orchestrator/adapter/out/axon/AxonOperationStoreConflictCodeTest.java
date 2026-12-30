package com.github.gluhov.iotplatform.orchestrator.adapter.out.axon;

import com.google.protobuf.ByteString;
import io.axoniq.axonserver.connector.ResultStream;
import io.axoniq.axonserver.connector.event.DcbEventChannel;
import io.axoniq.axonserver.grpc.event.dcb.Event;
import io.axoniq.axonserver.grpc.event.dcb.SequencedEvent;
import io.axoniq.axonserver.grpc.event.dcb.SourceEventsResponse;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AxonOperationStoreConflictCodeTest {
    @Test
    void givenSameKeyAndDifferentRequest_whenAccept_thenReportIdempotencyConflict() throws Exception {
        var mapper = new ObjectMapper();
        String keyHash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                .digest(mapper.writeValueAsBytes(new String[]{"issuer", "subject", "key"})));
        var store = withPrevious(mapper, keyHash);

        assertThatThrownBy(() -> store.accept("issuer", "subject", "key", "device", "new", null,
                Instant.now().plusSeconds(60)))
                .isInstanceOf(AxonOperationStore.Conflict.class).hasMessage("IDEMPOTENCY_CONFLICT");
    }

    @Test
    void givenOtherKeyAndBusyDevice_whenAccept_thenReportDeviceUpdateInProgress() throws Exception {
        var store = withPrevious(new ObjectMapper(), "other-key-hash");

        assertThatThrownBy(() -> store.accept("issuer", "subject", "key", "device", "new", null,
                Instant.now().plusSeconds(60)))
                .isInstanceOf(AxonOperationStore.Conflict.class).hasMessage("DEVICE_UPDATE_IN_PROGRESS");
    }

    private static AxonOperationStore withPrevious(ObjectMapper mapper, String keyHash) throws Exception {
        var channel = mock(DcbEventChannel.class);
        @SuppressWarnings("unchecked")
        ResultStream<SourceEventsResponse> stream = mock(ResultStream.class);
        var previous = new AxonOperationStore.Accepted(UUID.randomUUID(), "issuer", "subject", keyHash, "other-request-hash",
                "device", "old", null, Instant.now().plusSeconds(60));
        var event = Event.newBuilder().setName("UpdateAccepted")
                .setPayload(ByteString.copyFrom(mapper.writeValueAsBytes(previous))).build();
        when(stream.nextIfAvailable(anyLong(), any(TimeUnit.class))).thenReturn(
                SourceEventsResponse.newBuilder().setEvent(SequencedEvent.newBuilder().setEvent(event)).build(),
                SourceEventsResponse.newBuilder().setConsistencyMarker(1).build());
        when(channel.source(any())).thenReturn(stream);
        return new AxonOperationStore(channel, mapper, Duration.ofSeconds(5), Duration.ofMillis(10));
    }
}
