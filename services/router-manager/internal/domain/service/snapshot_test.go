package service

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"testing"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
)

func TestSnapshotPublishesCountsAndPending(t *testing.T) {
	log := &[]string{}
	store := newFakeStore(&fakeClock{now: t0}, log)
	store.counts = map[model.Status]int64{model.StatusNew: 2, model.StatusSent: 1}
	events := &fakeEventStore{log: log, pending: []model.Event{stuckEvent("e1"), stuckEvent("e2")}}
	metrics := newFakeMetrics()

	if err := NewSnapshot(store, events, metrics, slog.New(slog.DiscardHandler)).Tick(context.Background()); err != nil {
		t.Fatalf("Tick: %v", err)
	}
	if !reflect.DeepEqual(metrics.byStatus, store.counts) {
		t.Fatalf("статусы = %v, want %v", metrics.byStatus, store.counts)
	}
	if metrics.pending != 2 {
		t.Fatalf("events pending = %d, want 2", metrics.pending)
	}
}

func TestSnapshotErrorLeavesMetricsUntouched(t *testing.T) {
	log := &[]string{}
	store := newFakeStore(&fakeClock{now: t0}, log)
	store.countsErr = errors.New("connection refused")
	events := &fakeEventStore{log: log}
	metrics := newFakeMetrics()

	if err := NewSnapshot(store, events, metrics, slog.New(slog.DiscardHandler)).Tick(context.Background()); err == nil {
		t.Fatalf("ошибка снимка не возвращена")
	}
	if metrics.byStatus != nil {
		t.Fatalf("метрики статусов обновлены при ошибке: %v", metrics.byStatus)
	}
}
