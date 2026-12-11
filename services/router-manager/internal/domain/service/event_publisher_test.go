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

func stuckEvent(id string) model.Event {
	return model.Event{
		ID:          id,
		CommandID:   "cmd-" + id,
		Type:        model.EventCommandStuck,
		RouterID:    routerA,
		CommandType: model.TypeReboot,
		SentAt:      t0,
	}
}

func TestPublishLogsEveryEventBeforeConfirm(t *testing.T) {
	log := &[]string{}
	store := &fakeEventStore{log: log, pending: []model.Event{stuckEvent("e1"), stuckEvent("e2"), stuckEvent("e3")}}
	pub := NewEventPublisher(store, fakeEventLog{log: log}, slog.New(slog.DiscardHandler), 100)

	n, err := pub.Tick(context.Background())
	if err != nil || n != 3 {
		t.Fatalf("Tick = %d, %v; want 3, nil", n, err)
	}
	want := []string{"log:e1", "log:e2", "log:e3", "confirm"}
	if !reflect.DeepEqual(*log, want) {
		t.Fatalf("порядок = %v, want %v (подтверждение — только после всех строк)", *log, want)
	}
	if len(store.pending) != 0 || len(store.confirmed) != 3 {
		t.Fatalf("после публикации неподтверждённых = %d, подтверждено = %d", len(store.pending), len(store.confirmed))
	}
}

func TestPublishBatchLimitPassedToStore(t *testing.T) {
	log := &[]string{}
	store := &fakeEventStore{log: log, pending: []model.Event{stuckEvent("e1"), stuckEvent("e2"), stuckEvent("e3")}}
	pub := NewEventPublisher(store, fakeEventLog{log: log}, slog.New(slog.DiscardHandler), 2)

	n, err := pub.Tick(context.Background())
	if err != nil || n != 2 {
		t.Fatalf("Tick = %d, %v; want 2 (пачка)", n, err)
	}
	if len(store.pending) != 1 {
		t.Fatalf("осталось неподтверждённых = %d, want 1", len(store.pending))
	}
}

func TestPublishLoggerErrorLeavesEventsUnconfirmed(t *testing.T) {
	log := &[]string{}
	store := &fakeEventStore{log: log, pending: []model.Event{stuckEvent("e1"), stuckEvent("e2")}}
	pub := NewEventPublisher(store, fakeEventLog{log: log, failID: "e2"}, slog.New(slog.DiscardHandler), 100)

	if _, err := pub.Tick(context.Background()); err == nil {
		t.Fatalf("ошибка логгера не возвращена")
	}
	for _, c := range *log {
		if c == "confirm" {
			t.Fatalf("подтверждение после ошибки логгера: %v", *log)
		}
	}
	if len(store.confirmed) != 0 || len(store.pending) != 2 {
		t.Fatalf("подтверждено %d, неподтверждено %d; want 0 и 2", len(store.confirmed), len(store.pending))
	}

	// следующий такт, логгер восстановлен: оба события уходят снова
	pub = NewEventPublisher(store, fakeEventLog{log: log}, slog.New(slog.DiscardHandler), 100)
	if n, err := pub.Tick(context.Background()); err != nil || n != 2 {
		t.Fatalf("следующий такт = %d, %v; want 2, nil", n, err)
	}
	if len(store.confirmed) != 2 {
		t.Fatalf("после повтора подтверждено %d, want 2", len(store.confirmed))
	}
}

func TestPublishConfirmErrorLeavesEventsForNextTick(t *testing.T) {
	log := &[]string{}
	store := &fakeEventStore{log: log, pending: []model.Event{stuckEvent("e1")}, confirmErr: errors.New("connection reset")}
	pub := NewEventPublisher(store, fakeEventLog{log: log}, slog.New(slog.DiscardHandler), 100)

	if _, err := pub.Tick(context.Background()); err == nil {
		t.Fatalf("ошибка подтверждения не возвращена")
	}
	if len(store.confirmed) != 0 || len(store.pending) != 1 {
		t.Fatalf("событие отмечено при ошибке подтверждения: confirmed=%d pending=%d", len(store.confirmed), len(store.pending))
	}
}

// levelHandler — обработчик с управляемым Enabled и заданной ошибкой записи; записи складывает в recs.
type levelHandler struct {
	enabled bool
	err     error
	recs    *[]memRecord
}

func (h levelHandler) Enabled(context.Context, slog.Level) bool { return h.enabled }
func (h levelHandler) Handle(_ context.Context, r slog.Record) error {
	m := map[string]any{}
	r.Attrs(func(a slog.Attr) bool {
		m[a.Key] = a.Value.Any()
		return true
	})
	*h.recs = append(*h.recs, memRecord{Level: r.Level, Msg: r.Message, Attrs: m})
	return h.err
}
func (h levelHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h levelHandler) WithGroup(string) slog.Handler      { return h }

var errWrite = errors.New("запись недоступна")

func TestSlogEventLogReturnsWriteError(t *testing.T) {
	var recs []memRecord
	err := (SlogEventLog{Handler: levelHandler{enabled: true, err: errWrite, recs: &recs}}).WriteStuck(context.Background(), stuckEvent("e1"))
	if !errors.Is(err, errWrite) {
		t.Fatalf("WriteStuck = %v, want ошибка обработчика (errors.Is)", err)
	}
}

func TestPublishSlogWriteErrorLeavesEventUnconfirmed(t *testing.T) {
	var recs []memRecord
	log := &[]string{}
	store := &fakeEventStore{log: log, pending: []model.Event{stuckEvent("e1")}}
	logH := SlogEventLog{Handler: levelHandler{enabled: true, err: errWrite, recs: &recs}}
	pub := NewEventPublisher(store, logH, slog.New(slog.DiscardHandler), 100)

	if _, err := pub.Tick(context.Background()); err == nil {
		t.Fatalf("ошибка записи строки command_stuck не возвращена из Tick")
	}
	if len(store.confirmed) != 0 || len(store.pending) != 1 {
		t.Fatalf("событие отмечено при ошибке записи: confirmed=%d pending=%d; want 0 и 1", len(store.confirmed), len(store.pending))
	}
}

// Строка command_stuck пишется, даже если обработчик не разрешает уровень WARN (имитация LOG_LEVEL=ERROR):
// WriteStuck вызывает Handle напрямую и не спрашивает Enabled.
func TestSlogEventLogWritesWhenHandlerDisablesWarn(t *testing.T) {
	var recs []memRecord
	if err := (SlogEventLog{Handler: levelHandler{enabled: false, recs: &recs}}).WriteStuck(context.Background(), stuckEvent("e1")); err != nil {
		t.Fatalf("WriteStuck: %v", err)
	}
	if len(recs) != 1 || recs[0].Msg != "command stuck" {
		t.Fatalf("записей = %d, want 1 «command stuck» при Enabled=false", len(recs))
	}
}

func TestSlogEventLogWritesCommandStuckRecord(t *testing.T) {
	var recs []memRecord
	handler := memHandler{recs: &recs}
	sentAt := time.Date(2026, 11, 30, 11, 59, 0, 0, time.UTC)
	ev := model.Event{ID: "e1", CommandID: "cmd-1", Type: model.EventCommandStuck, RouterID: routerA, CommandType: model.TypeUpdateAgent, SentAt: sentAt}

	if err := (SlogEventLog{Handler: handler}).WriteStuck(context.Background(), ev); err != nil {
		t.Fatalf("WriteStuck: %v", err)
	}
	if len(recs) != 1 {
		t.Fatalf("записей = %d, want 1", len(recs))
	}
	r := recs[0]
	if r.Level != slog.LevelWarn || r.Msg != "command stuck" {
		t.Fatalf("уровень %s сообщение %q; want WARN «command stuck»", r.Level, r.Msg)
	}
	got, ok := r.Attrs["sent_at"].(time.Time)
	if !ok || !got.Equal(sentAt) {
		t.Fatalf("sent_at = %v, want %v", r.Attrs["sent_at"], sentAt)
	}
	delete(r.Attrs, "sent_at")
	want := map[string]any{
		"event":        "command_stuck",
		"event_id":     "e1",
		"command_id":   "cmd-1",
		"router_id":    routerA,
		"command_type": "UPDATE_AGENT",
	}
	if !reflect.DeepEqual(r.Attrs, want) {
		t.Fatalf("поля = %v\nwant %v", r.Attrs, want)
	}
}
