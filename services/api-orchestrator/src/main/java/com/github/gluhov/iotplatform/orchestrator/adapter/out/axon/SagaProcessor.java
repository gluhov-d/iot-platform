package com.github.gluhov.iotplatform.orchestrator.adapter.out.axon;

import java.time.Instant;

/** Продвигает курсор только через непрерывную последовательность завершённых операций. */
public final class SagaProcessor {
    private final AxonOperationStore store;
    private final SagaCursor cursor;
    private final SagaWorker worker;
    private final int pageSize;

    public SagaProcessor(AxonOperationStore store, SagaCursor cursor, SagaWorker worker, int pageSize) {
        if (pageSize < 1) throw new IllegalArgumentException("Размер страницы должен быть положительным");
        this.store = store;
        this.cursor = cursor;
        this.worker = worker;
        this.pageSize = pageSize;
    }

    public void tick() {
        cursor.process(this::advance);
    }

    private long advance(long completed) {
        long scanned = completed;
        boolean gap = false;
        while (true) {
            var page = store.pending(scanned, pageSize);
            for (var item : page) {
                scanned = item.position();
                worker.advance(item.operationId(), Instant.now());
                if (!gap && SagaWorker.terminal(store.state(item.operationId()))) completed = scanned;
                else gap = true;
            }
            if (page.size() < pageSize) return completed;
        }
    }
}
