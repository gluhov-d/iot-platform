package com.github.gluhov.iotplatform.orchestrator.domain.service;

import java.time.Instant;

/** После начала попытки неизвестный исход разрешает только сверку, не повтор команды. */
public final class AgentUpdateSaga {
    private AgentUpdateSaga() {}

    public enum Step { SET, CREATE, EVENT, CANCEL, RESTORE }
    public enum Outcome { NONE, CONFIRMED, REJECTED, UNKNOWN, CONFLICT }
    public enum Action { SEND, LOOKUP, FINISH }
    public record Decision(Action action, Step step, String status) {}

    public static Decision decide(Step step, boolean started, Outcome outcome, Instant deadline, Instant now) {
        var manual = new Decision(Action.FINISH, step, "MANUAL_REVIEW");
        if (outcome == Outcome.CONFLICT) return manual;
        if (outcome == Outcome.NONE || outcome == Outcome.UNKNOWN) {
            if (!now.isBefore(deadline)) return manual;
            return new Decision(started || outcome == Outcome.UNKNOWN ? Action.LOOKUP : Action.SEND, step, null);
        }
        boolean confirmed = outcome == Outcome.CONFIRMED;
        return switch (step) {
            case SET -> confirmed ? send(Step.CREATE) : new Decision(Action.FINISH, step, "FAILED");
            case CREATE -> send(confirmed ? Step.EVENT : Step.RESTORE);
            case EVENT -> confirmed ? new Decision(Action.FINISH, step, "SUCCEEDED") : send(Step.CANCEL);
            case CANCEL -> confirmed ? send(Step.RESTORE) : manual;
            case RESTORE -> confirmed ? new Decision(Action.FINISH, step, "ROLLED_BACK") : manual;
        };
    }

    private static Decision send(Step next) { return new Decision(Action.SEND, next, null); }
}
