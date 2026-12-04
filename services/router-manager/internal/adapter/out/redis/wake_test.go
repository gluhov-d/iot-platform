package redis

import (
	"testing"
	"time"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/port"
)

var _ port.WakeNotifier = (*Wake)(nil)
var _ port.Wakeups = (*Wake)(nil)

// streamCount — число зарегистрированных потоков (все роутеры).
func (w *Wake) streamCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for _, set := range w.streams {
		n += len(set)
	}
	return n
}

func expectSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("сигнал не пришёл за 1 с")
	}
}

func expectNoSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
		t.Fatal("пришёл лишний сигнал")
	case <-time.After(30 * time.Millisecond):
	}
}

func TestWakeDispatchReachesOnlySubscribersOfThatRouter(t *testing.T) {
	w := NewWake(nil, nil)
	a1, cancelA1 := w.Subscribe("r-1")
	a2, cancelA2 := w.Subscribe("r-1")
	b, cancelB := w.Subscribe("r-2")
	defer cancelA1()
	defer cancelA2()
	defer cancelB()

	w.dispatch("r-1")

	expectSignal(t, a1)
	expectSignal(t, a2)
	expectNoSignal(t, b)
}

func TestWakeDispatchCoalescesUnreadSignals(t *testing.T) {
	w := NewWake(nil, nil)
	ch, cancel := w.Subscribe("r-1")
	defer cancel()

	w.dispatch("r-1")
	w.dispatch("r-1")
	w.dispatch("r-1")

	expectSignal(t, ch)
	expectNoSignal(t, ch) // три сигнала без чтения — один
}

func TestWakeDispatchDoesNotBlockOnSlowStream(t *testing.T) {
	w := NewWake(nil, nil)
	_, cancel := w.Subscribe("r-1") // поток не читает
	defer cancel()

	done := make(chan struct{})
	go func() {
		for range 1000 {
			w.dispatch("r-1")
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("рассылка блокируется на медленном потоке")
	}
}

func TestWakeCancelUnsubscribesAndIsIdempotent(t *testing.T) {
	w := NewWake(nil, nil)
	ch, cancel := w.Subscribe("r-1")

	cancel()
	cancel()
	w.dispatch("r-1")

	expectNoSignal(t, ch)
	if n := w.streamCount(); n != 0 {
		t.Fatalf("подписок после cancel = %d, want 0", n)
	}
}

func TestWakeDispatchIgnoresUnknownRouter(t *testing.T) {
	w := NewWake(nil, nil)
	w.dispatch("нет-такого") // не паникует и не создаёт записей
	if n := w.streamCount(); n != 0 {
		t.Fatalf("подписок = %d, want 0", n)
	}
}
