package com.github.gluhov.iotplatform.orchestrator.adapter.out.axon;

import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.messaging.core.unitofwork.transaction.jdbc.JdbcTransactionalExecutorProvider;
import org.axonframework.messaging.eventhandling.processing.streaming.token.GlobalSequenceTrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.JdbcTokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.JdbcTokenStoreConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.PostgresTokenTableFactory;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.concurrent.ExecutionException;
import java.util.function.LongUnaryOperator;

/** Постоянный последовательный курсор с PostgreSQL advisory-lock для единственного владельца обработки. */
public final class SagaCursor {
    private static final String PROCESSOR = "api-orchestrator-saga-cursor";
    private static final int SEGMENT = 0;
    private static final long LOCK_KEY = 0x5341474143555253L;

    private final DataSource dataSource;
    private final JdbcTokenStore tokenStore;

    public SagaCursor(DataSource dataSource) {
        this.dataSource = dataSource;
        this.tokenStore = new JdbcTokenStore(new JdbcTransactionalExecutorProvider(dataSource),
                new JacksonConverter(), JdbcTokenStoreConfiguration.DEFAULT);
        this.tokenStore.createSchema(PostgresTokenTableFactory.INSTANCE);
    }

    /** Runs one batch while holding a cross-instance database lock; persists only a successful result. */
    public void process(LongUnaryOperator batch) {
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try (var statement = connection.prepareStatement("select pg_advisory_xact_lock(?)")) {
                statement.setLong(1, LOCK_KEY);
                statement.execute();
            }
            boolean claimed = false;
            try {
                long previous = readPosition();
                claimed = true;
                long completed = batch.applyAsLong(previous);
                tokenStore.storeToken(new GlobalSequenceTrackingToken(completed), PROCESSOR, SEGMENT, null).get();
                tokenStore.releaseClaim(PROCESSOR, SEGMENT, null).get();
                claimed = false;
                connection.commit();
            } catch (Exception failure) {
                try {
                    connection.rollback();
                } catch (SQLException rollbackFailure) {
                    failure.addSuppressed(rollbackFailure);
                }
                throw propagate(failure);
            } finally {
                if (claimed) {
                    try {
                        tokenStore.releaseClaim(PROCESSOR, SEGMENT, null).get();
                    } catch (Exception releaseFailure) {
                        // The Axon claim expires after process loss; preserve the original processing failure.
                    }
                }
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Не удалось выполнить обработку курсора", failure);
        }
    }

    private long readPosition() throws Exception {
        TrackingToken token;
        try {
            token = tokenStore.fetchToken(PROCESSOR, SEGMENT, null).get();
        } catch (ExecutionException missing) {
            tokenStore.initializeTokenSegments(PROCESSOR, 1, new GlobalSequenceTrackingToken(-1), null).get();
            token = tokenStore.fetchToken(PROCESSOR, SEGMENT, null).get();
        }
        if (!(token instanceof GlobalSequenceTrackingToken global)) {
            throw new IllegalStateException("Неожиданный тип позиции Axon TokenStore");
        }
        return global.getGlobalIndex();
    }

    private static RuntimeException propagate(Exception failure) {
        if (failure instanceof RuntimeException runtime) return runtime;
        return new IllegalStateException("Не удалось сохранить позицию обработки", failure);
    }
}
