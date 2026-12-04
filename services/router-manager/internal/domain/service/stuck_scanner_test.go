package service

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"testing"
	"time"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
)

func newScanner(store *fakeStuckStore, metrics *fakeMetrics) *StuckScanner {
	return NewStuckScanner(store, metrics, slog.New(slog.DiscardHandler), 60*time.Second, 100)
}

func TestStuckTickCountsEachTransitionedCommand(t *testing.T) {
	store := &fakeStuckStore{rows: []model.StuckCommand{
		{CommandID: "c1", RouterID: routerA, Type: model.TypeReboot, SentAt: t0},
		{CommandID: "c2", RouterID: routerB, Type: model.TypeUpdateAgent, SentAt: t0},
		{CommandID: "c3", RouterID: routerA, Type: model.TypeReboot, SentAt: t0},
	}}
	metrics := newFakeMetrics()

	n, err := newScanner(store, metrics).Tick(context.Background())
	if err != nil || n != 3 {
		t.Fatalf("Tick = %d, %v; want 3, nil", n, err)
	}
	want := []model.CommandType{model.TypeReboot, model.TypeUpdateAgent, model.TypeReboot}
	if !reflect.DeepEqual(metrics.stuck, want) {
		t.Fatalf("commands_stuck по типам = %v, want %v", metrics.stuck, want)
	}
}

func TestStuckTickUsesOneStoreOperationWithParams(t *testing.T) {
	store := &fakeStuckStore{}
	metrics := newFakeMetrics()

	if _, err := newScanner(store, metrics).Tick(context.Background()); err != nil {
		t.Fatalf("Tick: %v", err)
	}
	if !reflect.DeepEqual(store.calls, []string{"fail", "purge"}) {
		t.Fatalf("вызовы хранилища = %v, want [fail purge]", store.calls)
	}
	if store.gotTimeout != 60*time.Second || store.gotBatch != 100 {
		t.Fatalf("срок = %v, пачка = %d; want 60s, 100", store.gotTimeout, store.gotBatch)
	}
	if store.gotPurgeBatch != 100 {
		t.Fatalf("пачка очистки = %d, want 100", store.gotPurgeBatch)
	}
}

func TestStuckTickStoreErrorSkipsTick(t *testing.T) {
	store := &fakeStuckStore{failErr: errors.New("connection refused")}
	metrics := newFakeMetrics()

	n, err := newScanner(store, metrics).Tick(context.Background())
	if err == nil || n != 0 {
		t.Fatalf("Tick = %d, %v; want 0 и ошибку", n, err)
	}
	if len(metrics.stuck) != 0 {
		t.Fatalf("счётчик зависших = %v при ошибке хранилища", metrics.stuck)
	}
	if !reflect.DeepEqual(store.calls, []string{"fail"}) {
		t.Fatalf("вызовы = %v; при ошибке такт пропускается целиком (очистка не идёт)", store.calls)
	}
}

func TestStuckTickPurgeErrorKeepsCountedTransitions(t *testing.T) {
	store := &fakeStuckStore{
		rows:     []model.StuckCommand{{CommandID: "c1", Type: model.TypeReboot}},
		purgeErr: errors.New("deadlock detected"),
	}
	metrics := newFakeMetrics()

	n, err := newScanner(store, metrics).Tick(context.Background())
	if err == nil {
		t.Fatalf("ошибка очистки не возвращена")
	}
	if n != 1 || len(metrics.stuck) != 1 {
		t.Fatalf("переведённые команды учтены не полностью: n=%d stuck=%v", n, metrics.stuck)
	}
}

func TestStuckTickPurgesExpiredReplays(t *testing.T) {
	store := &fakeStuckStore{purged: 7}

	if _, err := newScanner(store, newFakeMetrics()).Tick(context.Background()); err != nil {
		t.Fatalf("Tick: %v", err)
	}
	if len(store.calls) != 2 || store.calls[1] != "purge" {
		t.Fatalf("очистка router_auth_replay не вызвана: %v", store.calls)
	}
}
