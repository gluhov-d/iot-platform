package com.github.gluhov.iotplatform.orchestrator.domain.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.Action;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.Decision;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.Outcome;
import com.github.gluhov.iotplatform.orchestrator.domain.service.AgentUpdateSaga.Step;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class AgentUpdateSagaTest {

    private static final Instant DEADLINE = Instant.parse("2026-12-20T12:00:00Z");
    private static final Instant BEFORE_DEADLINE = DEADLINE.minusNanos(1);
    private static final Instant AT_DEADLINE = DEADLINE;

    @Test
    void givenNewStep_whenBeforeDeadline_thenSendOnce() {
        assertDecision(Step.SET, false, Outcome.NONE, BEFORE_DEADLINE,
                Action.SEND, Step.SET, null);
        assertDecision(Step.SET, false, Outcome.NONE, AT_DEADLINE,
                Action.FINISH, Step.SET, "MANUAL_REVIEW");
    }

    @Test
    void decide_whenStartedAndOutcomeIsNone_looksUpBeforeDeadline() {
        assertDecision(Step.SET, true, Outcome.NONE, BEFORE_DEADLINE,
                Action.LOOKUP, Step.SET, null);
    }

    @Test
    void decide_whenStartedAndOutcomeIsUnknown_looksUpBeforeDeadline() {
        assertDecision(Step.CREATE, true, Outcome.UNKNOWN, BEFORE_DEADLINE,
                Action.LOOKUP, Step.CREATE, null);
    }

    @Test
    void decide_whenStartedAndDeadlineReached_requiresManualReviewWithoutResending() {
        assertDecision(Step.SET, true, Outcome.NONE, AT_DEADLINE,
                Action.FINISH, Step.SET, "MANUAL_REVIEW");
        assertDecision(Step.CREATE, true, Outcome.UNKNOWN, DEADLINE.plusNanos(1),
                Action.FINISH, Step.CREATE, "MANUAL_REVIEW");
    }

    @Test
    void decide_whenOutcomeIsConflict_requiresManualReviewForEveryStep() {
        for (Step step : Step.values()) {
            assertDecision(step, true, Outcome.CONFLICT, BEFORE_DEADLINE,
                    Action.FINISH, step, "MANUAL_REVIEW");
        }
    }

    @Test
    void decide_whenSetIsConfirmed_sendsCreate() {
        assertDecision(Step.SET, true, Outcome.CONFIRMED, BEFORE_DEADLINE,
                Action.SEND, Step.CREATE, null);
    }

    @Test
    void decide_whenSetIsRejected_finishesFailedWithoutCompensation() {
        assertDecision(Step.SET, true, Outcome.REJECTED, BEFORE_DEADLINE,
                Action.FINISH, Step.SET, "FAILED");
    }

    @Test
    void decide_whenCreateIsConfirmed_sendsEvent() {
        assertDecision(Step.CREATE, true, Outcome.CONFIRMED, BEFORE_DEADLINE,
                Action.SEND, Step.EVENT, null);
    }

    @Test
    void decide_whenCreateIsRejected_sendsRestoreWithoutCancel() {
        assertDecision(Step.CREATE, true, Outcome.REJECTED, BEFORE_DEADLINE,
                Action.SEND, Step.RESTORE, null);
    }

    @Test
    void decide_whenEventIsConfirmed_finishesSucceeded() {
        assertDecision(Step.EVENT, true, Outcome.CONFIRMED, BEFORE_DEADLINE,
                Action.FINISH, Step.EVENT, "SUCCEEDED");
    }

    @Test
    void decide_whenEventIsRejected_sendsCancel() {
        assertDecision(Step.EVENT, true, Outcome.REJECTED, BEFORE_DEADLINE,
                Action.SEND, Step.CANCEL, null);
    }

    @Test
    void decide_whenCancelIsConfirmed_sendsRestore() {
        assertDecision(Step.CANCEL, true, Outcome.CONFIRMED, BEFORE_DEADLINE,
                Action.SEND, Step.RESTORE, null);
    }

    @Test
    void decide_whenCancelIsRejected_requiresManualReviewWithoutRestore() {
        assertDecision(Step.CANCEL, true, Outcome.REJECTED, BEFORE_DEADLINE,
                Action.FINISH, Step.CANCEL, "MANUAL_REVIEW");
    }

    @Test
    void decide_whenRestoreIsConfirmed_finishesRolledBack() {
        assertDecision(Step.RESTORE, true, Outcome.CONFIRMED, BEFORE_DEADLINE,
                Action.FINISH, Step.RESTORE, "ROLLED_BACK");
    }

    @Test
    void decide_whenRestoreIsRejected_requiresManualReview() {
        assertDecision(Step.RESTORE, true, Outcome.REJECTED, BEFORE_DEADLINE,
                Action.FINISH, Step.RESTORE, "MANUAL_REVIEW");
    }

    private static void assertDecision(
            Step step,
            boolean started,
            Outcome outcome,
            Instant now,
            Action expectedAction,
            Step expectedStep,
            String expectedStatus) {
        Decision decision = AgentUpdateSaga.decide(step, started, outcome, DEADLINE, now);

        assertThat(decision.action()).isEqualTo(expectedAction);
        assertThat(decision.step()).isEqualTo(expectedStep);
        assertThat(decision.status()).isEqualTo(expectedStatus);
        if (expectedAction != Action.FINISH) {
            assertThat(decision.status()).isNull();
        }
    }
}
