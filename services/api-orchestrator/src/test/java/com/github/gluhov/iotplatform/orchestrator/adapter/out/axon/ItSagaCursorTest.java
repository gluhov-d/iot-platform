package com.github.gluhov.iotplatform.orchestrator.adapter.out.axon;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
@Timeout(60)
class ItSagaCursorTest {
    @Container
    final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:18.6-alpine");

    private SagaCursor cursor() {
        var source = new PGSimpleDataSource();
        source.setURL(POSTGRES.getJdbcUrl());
        source.setUser(POSTGRES.getUsername());
        source.setPassword(POSTGRES.getPassword());
        return new SagaCursor(source);
    }

    @Test
    void givenNoSavedPosition_whenProcessing_thenStartsAtMinusOneAndPersistsOnlySuccessfulResult() {
        var cursor = cursor();
        var seen = new AtomicInteger();
        cursor.process(last -> { seen.set((int) last); return 12; });
        assertEquals(-1, seen.get());

        assertThrows(IllegalStateException.class, () -> cursor.process(last -> {
            assertEquals(12, last);
            throw new IllegalStateException("batch failed");
        }));
        cursor.process(last -> {
            assertEquals(12, last);
            return 19;
        });
        cursor.process(last -> {
            assertEquals(19, last);
            return 19;
        });
    }

    @Test
    void givenTwoInstances_whenFirstBatchIsRunning_thenSecondStartsAfterItsCommittedPosition() throws Exception {
        var first = cursor();
        var second = cursor();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var secondSeen = new AtomicInteger(-2);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var a = executor.submit(() -> first.process(last -> {
                assertEquals(-1, last);
                entered.countDown();
                try {
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
                return 4;
            }));
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            var b = executor.submit(() -> second.process(last -> {
                secondSeen.set((int) last);
                return 5;
            }));
            Thread.sleep(300);
            assertEquals(-2, secondSeen.get(), "second batch must wait for the first cursor owner");
            release.countDown();
            a.get(10, TimeUnit.SECONDS);
            b.get(10, TimeUnit.SECONDS);
        }
        assertEquals(4, secondSeen.get());
    }

    @Test
    void givenBatchFailure_whenAnotherInstanceRetries_thenClaimIsReleasedAndPreviousPositionIsKept() {
        var first = cursor();
        var second = cursor();
        first.process(last -> 7);
        assertThrows(IllegalStateException.class, () -> first.process(last -> {
            assertEquals(7, last);
            throw new IllegalStateException("simulated worker crash");
        }));
        second.process(last -> {
            assertEquals(7, last);
            return 8;
        });
    }
}
