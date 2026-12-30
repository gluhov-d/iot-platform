package com.github.gluhov.iotplatform.orchestrator.config;

import org.springframework.boot.convert.DurationStyle;
import tools.jackson.databind.ObjectMapper;

import java.util.UUID;

/** Локальная команда доверенного оператора. Не регистрируется как HTTP-обработчик. */
public final class ResolveAgentReview {
    private ResolveAgentReview() {}

    public static void main(String[] args) {
        if (args.length != 5 || !"--reconciled".equals(args[0])) {
            throw new IllegalArgumentException("--reconciled operationId deviceId operatorId incidentId");
        }
        var id = UUID.fromString(args[1]);
        var env = System.getenv();
        var config = new SagaConfiguration();
        var factory = config.sagaAxonConnectionFactory("review-" + UUID.randomUUID(), "agent-review",
                env.get("SAGA_AXON_HOST"), Integer.parseInt(env.get("SAGA_AXON_PORT")));
        try {
            var store = config.axonOperationStore(factory, new ObjectMapper(), env.get("SAGA_AXON_CONTEXT"),
                    DurationStyle.detectAndParse(env.get("SAGA_AXON_TIMEOUT")),
                    DurationStyle.detectAndParse(env.get("ORCHESTRATOR_RESILIENCE_RETRY_BASE")));
            store.resolveManually(id, args[2], args[3], args[4]);
            System.out.println(store.state(id).status());
        } finally {
            factory.shutdown();
        }
    }
}
