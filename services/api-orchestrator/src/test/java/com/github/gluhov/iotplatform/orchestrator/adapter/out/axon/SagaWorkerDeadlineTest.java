package com.github.gluhov.iotplatform.orchestrator.adapter.out.axon;

import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.Outcome;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.Step;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SagaWorkerDeadlineTest {
    private static final Instant START = Instant.parse("2100-01-01T00:00:00Z");

    @Test
    void givenLookupCrossesDeadline_whenOutcomeUnknown_thenEnterManualReviewImmediately() {
        var journal = mock(AxonOperationStore.class);
        var id = UUID.randomUUID();
        givenPendingEvent(journal, id);
        var worker = worker(journal, Outcome.UNKNOWN, START.plusSeconds(2));

        worker.advance(id, START);

        verify(journal).record(any(), argThat(next -> "MANUAL_REVIEW".equals(next.status())),
                eq("ManualReviewRequired"), eq(false));
    }

    @Test
    void givenLookupBeforeDeadline_whenOutcomeUnknown_thenContinueReconciling() {
        var journal = mock(AxonOperationStore.class);
        var id = UUID.randomUUID();
        givenPendingEvent(journal, id);
        var worker = worker(journal, Outcome.UNKNOWN, START.plusMillis(500));

        worker.advance(id, START);

        verify(journal, never()).record(any(), any(), any(), eq(false));
    }

    @Test
    void givenLookupCrossesDeadline_whenOutcomeConfirmed_thenCompleteNormally() {
        var journal = mock(AxonOperationStore.class);
        var id = UUID.randomUUID();
        givenPendingEvent(journal, id);
        var worker = worker(journal, Outcome.CONFIRMED, START.plusSeconds(2));

        worker.advance(id, START);

        verify(journal).record(any(), argThat(next -> "SUCCEEDED".equals(next.status())),
                eq("ManualReviewRequired"), eq(true));
    }

    @Test
    void givenStartRecordCrossesDeadline_whenAdvancing_thenDoNotSendAfterDeadline() {
        var journal = mock(AxonOperationStore.class);
        var owner = mock(SagaWorker.Owner.class);
        var id = UUID.randomUUID();
        var accepted = new AxonOperationStore.Accepted(id, "issuer", "subject", "key", "request", "device",
                "version", null, START.plusSeconds(1));
        var ready = new AxonOperationStore.State(accepted, Step.EVENT, false, "router", null, "command", 0,
                "EVENT_PENDING", null);
        var started = new AxonOperationStore.State(accepted, Step.EVENT, true, "router", null, "command", 0,
                "EVENT_PENDING", null);
        when(journal.snapshot(id)).thenReturn(new AxonOperationStore.Snapshot(ready, 0),
                new AxonOperationStore.Snapshot(started, 1));
        when(journal.record(any(), any(), eq("AttemptStarted"), eq(false))).thenReturn(true);
        when(owner.invoke(any(), eq(false))).thenReturn(new SagaWorker.Reply(Outcome.UNKNOWN, null, null, null));
        var worker = new SagaWorker(journal, owner, null, Clock.fixed(START.plusSeconds(2), ZoneOffset.UTC));

        worker.advance(id, START);

        verify(owner, never()).invoke(any(), eq(false));
        verify(journal).record(any(), argThat(next -> "MANUAL_REVIEW".equals(next.status())),
                eq("ManualReviewRequired"), eq(false));
    }

    private static void givenPendingEvent(AxonOperationStore journal, UUID id) {
        var accepted = new AxonOperationStore.Accepted(id, "issuer", "subject", "key", "request", "device",
                "version", null, START.plusSeconds(1));
        var state = new AxonOperationStore.State(accepted, Step.EVENT, true, "router", null, "command", 0,
                "EVENT_PENDING", null);
        when(journal.snapshot(id)).thenReturn(new AxonOperationStore.Snapshot(state, 0));
    }

    private static SagaWorker worker(AxonOperationStore journal, Outcome outcome, Instant observed) {
        var clock = mock(Clock.class);
        when(clock.instant()).thenReturn(START, observed);
        return new SagaWorker(journal, (current, lookup) -> new SagaWorker.Reply(outcome, null, null, null),
                null, clock);
    }
}
