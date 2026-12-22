package com.github.gluhov.iotplatform.orchestrator.adapter.out.axon;

import java.util.List;
import java.util.UUID;
import java.util.function.LongUnaryOperator;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

class SagaProcessorTest {
    @Test
    void givenPendingFirst_whenLaterCompletes_thenKeepCursorBeforeGapAndProcessNextPage() {
        var cursor = mock(SagaCursor.class);
        var store = mock(AxonOperationStore.class);
        var worker = mock(SagaWorker.class);
        UUID first = UUID.randomUUID(), second = UUID.randomUUID();
        var state = mock(AxonOperationStore.State.class);
        when(state.status()).thenReturn("SET_PENDING");
        var done = mock(AxonOperationStore.State.class);
        when(done.status()).thenReturn("SUCCEEDED");
        when(store.pending(-1, 1)).thenReturn(List.of(new AxonOperationStore.Pending(3, first)));
        when(store.pending(3, 1)).thenReturn(List.of(new AxonOperationStore.Pending(7, second)));
        when(store.state(first)).thenReturn(state, done);
        when(store.state(second)).thenReturn(done);
        var positions = new java.util.ArrayList<Long>();
        doAnswer(invocation -> {
            positions.add(invocation.<LongUnaryOperator>getArgument(0).applyAsLong(-1));
            return null;
        }).when(cursor).process(any());
        var processor = new SagaProcessor(store, cursor, worker, 1);
        processor.tick();
        verify(worker).advance(eq(second), any());
        processor.tick();
        assertEquals(List.of(-1L, 7L), positions);
    }
}
