package com.github.gluhov.iotplatform.orchestrator.adapter.out.axon;

import com.github.gluhov.iotplatform.orchestrator.adapter.out.axon.AxonOperationStore.State;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.*;

import java.time.Clock;
import java.time.Instant;
import com.github.gluhov.iotplatform.orchestrator.support.OrchestrationMetrics;
import java.util.Set;
import java.util.UUID;

/** Один вызов владельца за проход. Только победитель записи AttemptStarted вправе отправлять команду. */
public final class SagaWorker {
    public record Reply(Outcome outcome, String routerId, String oldVersion, String commandId) {}
    @FunctionalInterface public interface Owner { Reply invoke(State state, boolean lookup); }
    private final AxonOperationStore journal;
    private final Owner owner;
    private final OrchestrationMetrics metrics;
    private final Clock clock;

    public SagaWorker(AxonOperationStore journal, Owner owner) {
        this(journal, owner, null);
    }

    public SagaWorker(AxonOperationStore journal, Owner owner, OrchestrationMetrics metrics) {
        this(journal, owner, metrics, Clock.systemUTC());
    }

    SagaWorker(AxonOperationStore journal, Owner owner, OrchestrationMetrics metrics, Clock clock) {
        this.clock = clock;
        this.metrics = metrics;
        this.journal = journal;
        this.owner = owner;
    }

    public static boolean terminal(State state) {
        return Set.of("SUCCEEDED", "ROLLED_BACK", "FAILED", "MANUAL_REVIEW", "RESOLVED_MANUALLY").contains(state.status());
    }

    public void advance(UUID id, Instant now) {
        var snapshot = journal.snapshot(id);
        State current = snapshot.state();
        if (terminal(current)) return;
        var deadline = current.accepted().deadline();
        var action = AgentUpdateSaga.decide(current.step(), current.started(), Outcome.NONE, deadline, now).action();
        if (action == Action.SEND) {
            var attempt = new State(current.accepted(), current.step(), true, current.routerId(), current.oldVersion(),
                    current.commandId(), current.timestampMs(), current.step() + "_PENDING", null);
            if (!journal.record(snapshot, attempt, "AttemptStarted", false)) return;
            snapshot = journal.snapshot(id);
            if (!snapshot.state().equals(attempt)) return;
            current = attempt;
        }
        if (!clock.instant().isBefore(deadline)) action = Action.FINISH;
        Reply reply = action == Action.FINISH ? new Reply(Outcome.UNKNOWN, null, null, null)
                : owner.invoke(current, action == Action.LOOKUP);
        var observed = clock.instant();
        var decision = AgentUpdateSaga.decide(current.step(), true, reply.outcome(), deadline, observed.isAfter(now) ? observed : now);
        if (decision.action() == Action.LOOKUP) return;
        boolean finished = decision.action() == Action.FINISH;
        boolean applied = reply.outcome() == Outcome.CONFIRMED;
        boolean set = applied && current.step() == Step.SET;
        String status = finished ? decision.status() : decision.step() + "_PENDING";
        String reason = action == Action.FINISH ? "DEADLINE_EXCEEDED" : !applied ? current.step() + "_" + reply.outcome() : current.reason();
        State next = new State(current.accepted(), decision.step(), false,
                set ? reply.routerId() : current.routerId(), set ? reply.oldVersion() : current.oldVersion(),
                applied && current.step() == Step.CREATE ? reply.commandId() : current.commandId(),
                current.timestampMs(), status, reason);
        if (journal.record(snapshot, next, finished ? "ManualReviewRequired" : "StepResolved",
                finished && !"MANUAL_REVIEW".equals(status)) && metrics != null) {
            metrics.transition(status, current.step().name());
            if (current.step() == Step.CANCEL || current.step() == Step.RESTORE) {
                metrics.compensation(current.step().name(), reply.outcome().name());
            }
        }
    }
}
