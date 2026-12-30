package com.github.gluhov.iotplatform.orchestrator.adapter.out.axon;

import io.axoniq.axonserver.connector.ResultStream;
import io.axoniq.axonserver.connector.event.DcbEventChannel;
import io.axoniq.axonserver.grpc.event.dcb.ConsistencyCondition;
import io.axoniq.axonserver.grpc.event.dcb.Event;
import io.axoniq.axonserver.grpc.event.dcb.SequencedEvent;
import io.axoniq.axonserver.grpc.event.dcb.SourceEventsResponse;
import io.axoniq.axonserver.grpc.event.dcb.TaggedEvent;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AxonOperationStoreDeadlineTest {
    @Test
    void givenSlowInitialRead_whenAppendingAcceptance_thenUseRemainingBudget() throws Exception {
        var channel = mock(DcbEventChannel.class);
        @SuppressWarnings("unchecked")
        ResultStream<SourceEventsResponse> initial = mock(ResultStream.class);
        @SuppressWarnings("unchecked")
        CompletableFuture<io.axoniq.axonserver.grpc.event.dcb.AppendEventsResponse> ack = mock(CompletableFuture.class);
        var allowance = new AtomicLong();
        when(initial.nextIfAvailable(anyLong(), any(TimeUnit.class))).thenAnswer(call -> {
            TimeUnit.MILLISECONDS.sleep(150);
            return SourceEventsResponse.newBuilder().setConsistencyMarker(0).build();
        });
        when(channel.source(any())).thenReturn(initial);
        when(channel.append(any(ConsistencyCondition.class), any(TaggedEvent.class))).thenReturn(ack);
        when(ack.get(anyLong(), any(TimeUnit.class))).thenAnswer(call -> {
            allowance.set(((TimeUnit) call.getArgument(1)).toNanos(call.getArgument(0)));
            throw new TimeoutException();
        });
        var store = new AxonOperationStore(channel, new ObjectMapper(), Duration.ofMillis(400), Duration.ofMillis(10));

        assertThatThrownBy(() -> store.accept("issuer", "subject", "key", "device", "version", null,
                Instant.now().plusSeconds(60))).isInstanceOf(IllegalStateException.class).hasCauseInstanceOf(TimeoutException.class);

        assertThat(allowance.get()).isPositive().isLessThan(Duration.ofMillis(350).toNanos());
    }

    @Test
    void givenSlowInitialHistory_whenReadingOperation_thenStopWithinBudget() throws Exception {
        var channel = mock(DcbEventChannel.class);
        @SuppressWarnings("unchecked")
        ResultStream<SourceEventsResponse> slow = mock(ResultStream.class);
        var rows = slowHistory(slow);
        when(channel.source(any())).thenReturn(slow);
        var store = new AxonOperationStore(channel, new ObjectMapper(), Duration.ofMillis(400), Duration.ofMillis(10));

        long started = System.nanoTime();
        assertThatThrownBy(() -> store.state(UUID.randomUUID())).isInstanceOf(IllegalStateException.class);
        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        assertThat(elapsed).as("срок включает все порции истории операции").isLessThan(850);
        assertThat(rows.get()).isLessThan(5);
    }

    @Test
    void givenSlowQueueHistory_whenReadingPending_thenStopWithinBudget() throws Exception {
        var channel = mock(DcbEventChannel.class);
        @SuppressWarnings("unchecked")
        ResultStream<SourceEventsResponse> slow = mock(ResultStream.class);
        var rows = slowHistory(slow);
        when(channel.source(any())).thenReturn(slow);
        var store = new AxonOperationStore(channel, new ObjectMapper(), Duration.ofMillis(400), Duration.ofMillis(10));

        long started = System.nanoTime();
        assertThatThrownBy(() -> store.pending(-1, 10)).isInstanceOf(IllegalStateException.class);
        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        assertThat(elapsed).as("срок включает все порции очереди").isLessThan(850);
        assertThat(rows.get()).isLessThan(5);
    }

    private static AtomicInteger slowHistory(ResultStream<SourceEventsResponse> stream) throws Exception {
        var marker = SourceEventsResponse.newBuilder().setConsistencyMarker(0).build();
        var noise = SourceEventsResponse.newBuilder().setEvent(SequencedEvent.newBuilder()
                .setEvent(Event.newBuilder().setName("Ignored"))).build();
        var rows = new AtomicInteger();
        when(stream.nextIfAvailable(anyLong(), any(TimeUnit.class))).thenAnswer(call -> {
            long remaining = ((TimeUnit) call.getArgument(1)).toNanos(call.getArgument(0));
            long delay = Duration.ofMillis(200).toNanos();
            TimeUnit.NANOSECONDS.sleep(Math.min(remaining, delay));
            if (remaining < delay) return null;
            return rows.incrementAndGet() < 5 ? noise : marker;
        });
        return rows;
    }

    @Test
    void givenConflictAndSlowHistory_whenDeadlineExpires_thenStopReadingWithinBudget() throws Exception {
        var channel = mock(DcbEventChannel.class);
        @SuppressWarnings("unchecked")
        ResultStream<SourceEventsResponse> initial = mock(ResultStream.class);
        @SuppressWarnings("unchecked")
        ResultStream<SourceEventsResponse> slow = mock(ResultStream.class);
        var marker = SourceEventsResponse.newBuilder().setConsistencyMarker(0).build();
        var noise = SourceEventsResponse.newBuilder().setEvent(SequencedEvent.newBuilder()
                .setEvent(Event.newBuilder().setName("Ignored"))).build();
        var rows = new AtomicInteger();
        when(initial.nextIfAvailable(anyLong(), any(TimeUnit.class))).thenReturn(marker);
        when(slow.nextIfAvailable(anyLong(), any(TimeUnit.class))).thenAnswer(call -> {
            long remaining = ((TimeUnit) call.getArgument(1)).toNanos(call.getArgument(0));
            long delay = Duration.ofMillis(200).toNanos();
            TimeUnit.NANOSECONDS.sleep(Math.min(remaining, delay));
            if (remaining < delay) return null;
            return rows.incrementAndGet() < 5 ? noise : marker;
        });
        when(channel.source(any())).thenReturn(initial, slow);
        when(channel.append(any(ConsistencyCondition.class), any(TaggedEvent.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("ConsistencyConditionException")));
        var store = new AxonOperationStore(channel, new ObjectMapper(), Duration.ofMillis(400), Duration.ofMillis(10));

        long started = System.nanoTime();
        assertThatThrownBy(() -> store.accept("issuer", "subject", "key", "device", "version", null,
                Instant.now().plusSeconds(60))).isInstanceOf(IllegalStateException.class);
        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        assertThat(elapsed).as("ограничение включает получение всех порций истории").isLessThan(850);
        assertThat(rows.get()).isLessThan(5);
    }
}
