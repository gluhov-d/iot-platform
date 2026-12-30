package com.github.gluhov.iotplatform.deviceservice.config;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class AgentJournalDatabaseConfigurationTest {
    @Test
    void givenJournalClient_whenRegistered_thenDoesNotReplaceReplicaClient() throws Exception {
        var client = java.util.Arrays.stream(AgentJournalDatabaseConfiguration.class.getDeclaredMethods())
                .filter(method -> method.getName().equals("agentJournalJdbcClient")).findFirst().orElseThrow();
        assertThat(client.getAnnotation(org.springframework.context.annotation.Bean.class).defaultCandidate()).isFalse();
    }
}
