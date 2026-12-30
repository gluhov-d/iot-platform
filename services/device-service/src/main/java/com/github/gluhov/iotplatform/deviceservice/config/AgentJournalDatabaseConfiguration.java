package com.github.gluhov.iotplatform.deviceservice.config;

import com.zaxxer.hikari.HikariDataSource;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Отдельный пользователь Proxy с доступом на чтение журнала на первичных шардах. */
@Configuration(proxyBeanMethods = false)
public class AgentJournalDatabaseConfiguration {

    @Bean(defaultCandidate = false, destroyMethod = "close")
    HikariDataSource agentJournalDataSource(@Value("${DEVICES_JOURNAL_DB_URL}") String url,
                                            @Value("${DEVICES_JOURNAL_DB_USER}") String user,
                                            @Value("${DEVICES_JOURNAL_DB_PASSWORD}") String password,
                                            @Value("${spring.datasource.hikari.connection-timeout}") long timeout,
                                            @Value("${spring.datasource.hikari.initialization-fail-timeout}") long initTimeout) {
        var pool = new HikariDataSource();
        pool.setPoolName("device-agent-journal-primary");
        pool.setJdbcUrl(url);
        pool.setUsername(user);
        pool.setPassword(password);
        pool.setReadOnly(true);
        pool.setConnectionTimeout(timeout);
        pool.setInitializationFailTimeout(initTimeout);
        return pool;
    }

    @Bean(defaultCandidate = false)
    JdbcClient agentJournalJdbcClient(@Qualifier("agentJournalDataSource") HikariDataSource pool) {
        return JdbcClient.create(pool);
    }
}
