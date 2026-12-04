package service

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/port"
)

// Заглушки потоковой выдачи. Хранилище из fakes_test.go не рассчитано на параллельный доступ, а потоки Watch
// работают в своих горутинах, поэтому оно оборачивается замком.

var (
	_ port.Wakeups      = (*fakeWakeups)(nil)
	_ port.WatchMetrics = (*fakeWatchMetrics)(nil)
)

type syncStore struct {
	mu     sync.Mutex
	issues int
	// firstDelay — пауза перед самой первой выдачей хранилища: поток стартует поздно (нагруженная машина), и команда,
	// созданная тестом сразу после открытия потока, успевает попасть в хранилище до первой проверки.
	firstDelay time.Duration
	delayed    atomic.Bool
	port.CommandStore
}

func (s *syncStore) Create(ctx context.Context, cmd model.Command) (model.Command, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.CommandStore.Create(ctx, cmd)
}

func (s *syncStore) IssueNext(ctx context.Context, routerID string) (*model.Command, bool, error) {
	if s.firstDelay > 0 && s.delayed.CompareAndSwap(false, true) {
		time.Sleep(s.firstDelay)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.issues++
	return s.CommandStore.IssueNext(ctx, routerID)
}

func (s *syncStore) issueCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.issues
}

type fakeWakeups struct {
	mu          sync.Mutex
	subs        map[string][]chan struct{}
	onSubscribe func()
}

func newFakeWakeups() *fakeWakeups { return &fakeWakeups{subs: map[string][]chan struct{}{}} }

func (w *fakeWakeups) Subscribe(routerID string) (<-chan struct{}, func()) {
	if h := w.onSubscribe; h != nil {
		h()
	}
	ch := make(chan struct{}, 1)
	w.mu.Lock()
	w.subs[routerID] = append(w.subs[routerID], ch)
	w.mu.Unlock()
	return ch, func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		kept := w.subs[routerID][:0]
		for _, c := range w.subs[routerID] {
			if c != ch {
				kept = append(kept, c)
			}
		}
		w.subs[routerID] = kept
	}
}

// wake доставляет сигнал всем потокам роутера; не прочитанный сигнал сливается со следующим.
func (w *fakeWakeups) wake(routerID string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, c := range w.subs[routerID] {
		select {
		case c <- struct{}{}:
		default:
		}
	}
}

func (w *fakeWakeups) active(routerID string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.subs[routerID])
}

type fakeWatchMetrics struct {
	port.Metrics // DispatchObserved вызывается из нескольких потоков — свой метод с замком ниже
	mu           sync.Mutex
	deliveries   map[port.WatchTrigger]int
	dispatch     []time.Duration
}

func newFakeWatchMetrics() *fakeWatchMetrics {
	return &fakeWatchMetrics{Metrics: newFakeMetrics(), deliveries: map[port.WatchTrigger]int{}}
}

func (m *fakeWatchMetrics) WatchDelivery(t port.WatchTrigger) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deliveries[t]++
}

func (m *fakeWatchMetrics) DispatchObserved(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dispatch = append(m.dispatch, d)
}

func (m *fakeWatchMetrics) count(t port.WatchTrigger) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.deliveries[t]
}

type watchFixture struct {
	svc     *CommandService
	store   *syncStore
	wakes   *fakeWakeups
	metrics *fakeWatchMetrics
}

// longFallback — резервный таймер, который за время теста не срабатывает: доставка идёт по сигналу.
const longFallback = time.Hour

func newWatchFixture(fallback time.Duration) *watchFixture {
	log := &[]string{}
	clock := &fakeClock{now: t0.Add(time.Minute)}
	st := &syncStore{CommandStore: newFakeStore(clock, log), firstDelay: 40 * time.Millisecond}
	wakes := newFakeWakeups()
	m := newFakeWatchMetrics()
	svc := NewCommandService(st, newFakeCache(log), m, clock, &fakeIDs{}, slog.New(slog.DiscardHandler), defaultOpts)
	svc.WithWatch(WatchDeps{Wakeups: wakes, Metrics: m, FallbackInterval: fallback})
	return &watchFixture{svc: svc, store: st, wakes: wakes, metrics: m}
}

// create кладёт команду прямо в хранилище, без сигнала: так видно, чем именно её доставили.
func (w *watchFixture) create(t *testing.T, router, req string) model.Command {
	t.Helper()
	in := rebootInput(router, req)
	saved, created, err := w.store.Create(context.Background(), in.Pending(req))
	if err != nil || !created {
		t.Fatalf("Create = created %v, err %v", created, err)
	}
	return saved
}

// stream — запущенный Watch: полученные команды и итог.
type stream struct {
	got    chan model.Command
	done   chan error
	cancel context.CancelFunc
}

// open запускает Watch и возвращается, когда поток сделал первую проверку базы: подписка на сигналы оформлена раньше
// (Watch подписывается до проверки), а команда, созданная тестом после open, доставляется по сигналу или резервом, а не
// первой проверкой (`initial`). Паузой фиксированной длины это не ловится: на нагруженной машине горутина стартует позже.
func (w *watchFixture) open(t *testing.T, router string, send func(model.Command) error) *stream {
	t.Helper()
	before := w.store.issueCalls()
	ctx, cancel := context.WithCancel(context.Background())
	s := &stream{got: make(chan model.Command, 16), done: make(chan error, 1), cancel: cancel}
	if send == nil {
		send = func(c model.Command) error { s.got <- c; return nil }
	}
	go func() { s.done <- w.svc.Watch(ctx, router, send) }()
	deadline := time.Now().Add(3 * time.Second)
	for w.store.issueCalls() <= before {
		if time.Now().After(deadline) {
			t.Fatal("поток не сделал первую проверку базы за 3 с")
		}
		time.Sleep(time.Millisecond)
	}
	return s
}

func (s *stream) recv(t *testing.T) model.Command {
	t.Helper()
	select {
	case c := <-s.got:
		return c
	case <-time.After(3 * time.Second):
		t.Fatal("команда в поток не пришла за 3 с")
		return model.Command{}
	}
}

func (s *stream) expectNone(t *testing.T, wait time.Duration) {
	t.Helper()
	select {
	case c := <-s.got:
		t.Fatalf("в поток пришла лишняя команда %s", c.ID)
	case <-time.After(wait):
	}
}

func (s *stream) stop(t *testing.T) error {
	t.Helper()
	s.cancel()
	select {
	case err := <-s.done:
		return err
	case <-time.After(3 * time.Second):
		t.Fatal("Watch не завершился за 3 с после отмены")
		return nil
	}
}

func TestWatchInitialDeliversPendingCommandsInOrder(t *testing.T) {
	w := newWatchFixture(longFallback)
	first := w.create(t, routerA, "req-1")
	second := w.create(t, routerA, "req-2")
	w.create(t, routerB, "req-3") // чужой роутер

	s := w.open(t, routerA, nil)
	got1, got2 := s.recv(t), s.recv(t)

	if got1.ID != first.ID || got2.ID != second.ID {
		t.Fatalf("порядок = %s, %s; want %s, %s", got1.ID, got2.ID, first.ID, second.ID)
	}
	if got1.Status != model.StatusSent || got2.Status != model.StatusSent {
		t.Fatalf("статусы = %s, %s; want SENT: выдача переводит команду в SENT", got1.Status, got2.Status)
	}
	s.expectNone(t, 50*time.Millisecond)
	if n := w.metrics.count(port.TriggerInitial); n != 2 {
		t.Fatalf("watch_deliveries{initial} = %d, want 2", n)
	}
	if err := s.stop(t); err != nil {
		t.Fatalf("Watch после отмены = %v, want nil", err)
	}
}

func TestWatchSignalDeliversCommandWithoutWaitingForFallback(t *testing.T) {
	w := newWatchFixture(longFallback)
	s := w.open(t, routerA, nil)
	s.expectNone(t, 50*time.Millisecond) // поток открыт, команд нет

	cmd := w.create(t, routerA, "req-1")
	w.wakes.wake(routerA)

	if got := s.recv(t); got.ID != cmd.ID {
		t.Fatalf("команда = %s, want %s", got.ID, cmd.ID)
	}
	if n := w.metrics.count(port.TriggerNotify); n != 1 {
		t.Fatalf("watch_deliveries{notify} = %d, want 1", n)
	}
	if n := w.metrics.count(port.TriggerFallback); n != 0 {
		t.Fatalf("watch_deliveries{fallback} = %d, want 0", n)
	}
	w.metrics.mu.Lock()
	observed := len(w.metrics.dispatch)
	w.metrics.mu.Unlock()
	if observed != 1 {
		t.Fatalf("задержек выдачи записано %d, want 1 (как у опроса)", observed)
	}
	_ = s.stop(t)
}

func TestWatchSignalForOtherRouterDoesNotDeliver(t *testing.T) {
	w := newWatchFixture(longFallback)
	s := w.open(t, routerA, nil)
	w.create(t, routerB, "req-1")

	w.wakes.wake(routerB)

	s.expectNone(t, 100*time.Millisecond)
	_ = s.stop(t)
}

func TestWatchFallbackDeliversCommandWithoutSignal(t *testing.T) {
	w := newWatchFixture(20 * time.Millisecond)
	s := w.open(t, routerA, nil)
	s.expectNone(t, 5*time.Millisecond)

	cmd := w.create(t, routerA, "req-1") // сигнала нет: Redis недоступен или сообщение потеряно

	if got := s.recv(t); got.ID != cmd.ID {
		t.Fatalf("команда = %s, want %s", got.ID, cmd.ID)
	}
	if n := w.metrics.count(port.TriggerFallback); n != 1 {
		t.Fatalf("watch_deliveries{fallback} = %d, want 1", n)
	}
	_ = s.stop(t)
}

func TestWatchTwoStreamsOfOneRouterGetEachCommandExactlyOnce(t *testing.T) {
	w := newWatchFixture(longFallback)
	a, b := w.open(t, routerA, nil), w.open(t, routerA, nil)
	const total = 6
	want := map[string]bool{}
	for i := range total {
		want[w.create(t, routerA, "req-"+string(rune('a'+i))).ID] = true
	}
	w.wakes.wake(routerA)

	seen := map[string]int{}
	deadline := time.After(3 * time.Second)
	for received := 0; received < total; {
		select {
		case c := <-a.got:
			seen[c.ID]++
		case c := <-b.got:
			seen[c.ID]++
		case <-deadline:
			t.Fatalf("получено %d команд из %d: %v", received, total, seen)
		}
		received++
	}
	a.expectNone(t, 50*time.Millisecond)
	b.expectNone(t, 50*time.Millisecond)
	for id := range want {
		if seen[id] != 1 {
			t.Errorf("команда %s доставлена %d раз, want 1", id, seen[id])
		}
	}
	_ = a.stop(t)
	_ = b.stop(t)
}

func TestWatchCoalescedSignalsDrainAllPendingCommands(t *testing.T) {
	w := newWatchFixture(longFallback)
	s := w.open(t, routerA, nil)
	s.expectNone(t, 20*time.Millisecond)
	for i := range 3 {
		w.create(t, routerA, "req-"+string(rune('a'+i)))
	}
	w.wakes.wake(routerA) // три команды — один сигнал

	for range 3 {
		s.recv(t)
	}
	_ = s.stop(t)
}

func TestWatchCancelStopsStreamAndUnsubscribes(t *testing.T) {
	w := newWatchFixture(longFallback)
	s := w.open(t, routerA, nil)
	s.expectNone(t, 20*time.Millisecond)
	if n := w.wakes.active(routerA); n != 1 {
		t.Fatalf("подписок = %d, want 1", n)
	}

	if err := s.stop(t); err != nil {
		t.Fatalf("Watch после отмены = %v, want nil", err)
	}
	if n := w.wakes.active(routerA); n != 0 {
		t.Fatalf("после остановки подписок = %d, want 0", n)
	}
}

func TestWatchSubscribesBeforeFirstIssue(t *testing.T) {
	w := newWatchFixture(longFallback)
	var issuesAtSubscribe atomic.Int64
	issuesAtSubscribe.Store(-1)
	w.wakes.onSubscribe = func() { issuesAtSubscribe.Store(int64(w.store.issueCalls())) }

	s := w.open(t, routerA, nil)
	s.expectNone(t, 20*time.Millisecond)

	// Сигнал, пришедший между первой проверкой базы и подпиской, потерялся бы до ближайшего резерва.
	if n := issuesAtSubscribe.Load(); n != 0 {
		t.Fatalf("к моменту подписки выдач было %d, want 0: подписка идёт раньше первой проверки", n)
	}
	_ = s.stop(t)
}

func TestWatchSendErrorEndsStreamAndLeavesCommandSent(t *testing.T) {
	w := newWatchFixture(longFallback)
	cmd := w.create(t, routerA, "req-1")
	broken := errors.New("поток оборван")

	s := w.open(t, routerA, func(model.Command) error { return broken })

	select {
	case err := <-s.done:
		if !errors.Is(err, broken) {
			t.Fatalf("Watch = %v, want ошибку отправки", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Watch не завершился после ошибки отправки")
	}
	// Команда выдана и не доставлена: дальше как у опроса — SENT, нет ответа → FAILED (TIMEOUT).
	cur, err := w.store.Get(context.Background(), cmd.ID)
	if err != nil || cur.Status != model.StatusSent {
		t.Fatalf("команда = %+v, err %v; want SENT", cur, err)
	}
	if n := w.wakes.active(routerA); n != 0 {
		t.Fatalf("после ошибки подписок = %d, want 0", n)
	}
}

func TestWatchStorageErrorEndsStreamAsUnavailable(t *testing.T) {
	w := newWatchFixture(longFallback)
	w.store.CommandStore.(*fakeStore).issueErr = errors.New("connection refused")

	s := w.open(t, routerA, nil)

	select {
	case err := <-s.done:
		if !errors.Is(err, model.ErrStorageUnavailable) {
			t.Fatalf("Watch = %v, want ErrStorageUnavailable", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Watch не завершился при ошибке хранилища")
	}
}

func TestWatchWithoutConfigurationFails(t *testing.T) {
	f := newFixture(defaultOpts)

	err := f.svc.Watch(context.Background(), routerA, func(model.Command) error { return nil })

	if !errors.Is(err, ErrWatchDisabled) {
		t.Fatalf("Watch без WithWatch = %v, want ErrWatchDisabled", err)
	}
}

// --- Create: сигнал после фиксации ---

type fakeNotifier struct {
	log   *[]string
	err   error
	calls int
}

func (n *fakeNotifier) Notify(_ context.Context, routerID string) error {
	n.calls++
	*n.log = append(*n.log, "notify:"+routerID)
	return n.err
}

func newNotifyFixture(opts Options) (*fixture, *fakeNotifier) {
	f := newFixture(opts)
	n := &fakeNotifier{log: f.log}
	f.svc.WithWatch(WatchDeps{Wakeups: newFakeWakeups(), Metrics: newFakeWatchMetrics(), FallbackInterval: longFallback, Notifier: n})
	return f, n
}

func TestCreateNotifiesRouterAfterCommitAndGenerationBump(t *testing.T) {
	f, n := newNotifyFixture(defaultOpts)

	mustCreate(t, f, routerA, requestID)

	want := []string{"store.create", "cache.bump", "notify:" + routerA}
	if !reflect.DeepEqual(*f.log, want) {
		t.Fatalf("вызовы = %v, want %v: сигнал только после фиксации и сброса поколения", *f.log, want)
	}
	if n.calls != 1 {
		t.Fatalf("сигналов = %d, want 1", n.calls)
	}
}

func TestCreateNotifiesWhenNegCacheDisabled(t *testing.T) {
	f, n := newNotifyFixture(Options{NegCacheEnabled: false})

	mustCreate(t, f, routerA, requestID)

	if n.calls != 1 {
		t.Fatalf("сигналов = %d, want 1: поток не зависит от негативного кэша", n.calls)
	}
}

func TestCreateNotifyFailureDoesNotChangeResponse(t *testing.T) {
	f, n := newNotifyFixture(defaultOpts)
	n.err = errors.New("redis недоступен")

	cmd, created, err := f.svc.Create(context.Background(), rebootInput(routerA, requestID))

	if err != nil || !created || cmd.RouterID != routerA {
		t.Fatalf("Create = %+v, created %v, err %v; want успех: ошибка сигнала ответ не меняет", cmd, created, err)
	}
	if f.metrics.cacheErrs[port.CacheOpWake] != 1 {
		t.Fatalf("cache_errors{op=wake} = %d, want 1", f.metrics.cacheErrs[port.CacheOpWake])
	}
}

func TestCreateReplayNotifiesAgain(t *testing.T) {
	f, n := newNotifyFixture(defaultOpts)

	mustCreate(t, f, routerA, requestID)
	_, created, err := f.svc.Create(context.Background(), rebootInput(routerA, requestID))

	// Повтор восстанавливает потерянный сигнал, как и сброс поколения.
	if err != nil || created {
		t.Fatalf("повтор: created %v, err %v; want created=false", created, err)
	}
	if n.calls != 2 {
		t.Fatalf("сигналов = %d, want 2", n.calls)
	}
}

func TestCreateWithoutCommitDoesNotNotify(t *testing.T) {
	f, n := newNotifyFixture(defaultOpts)
	f.store.createErr = errors.New("connection refused")
	if _, _, err := f.svc.Create(context.Background(), rebootInput(routerA, requestID)); err == nil {
		t.Fatal("Create без записи вернул nil")
	}
	if _, _, err := f.svc.Create(context.Background(), model.NewCommand{RouterID: routerA}); err == nil {
		t.Fatal("Create с неверным входом вернул nil")
	}
	if n.calls != 0 {
		t.Fatalf("сигналов = %d, want 0: команды нет в хранилище", n.calls)
	}
}

func TestCreateWithoutNotifierStillWorks(t *testing.T) {
	f := newFixture(defaultOpts)
	f.svc.WithWatch(WatchDeps{Wakeups: newFakeWakeups(), Metrics: newFakeWatchMetrics(), FallbackInterval: longFallback})

	mustCreate(t, f, routerA, requestID) // Notifier не задан: Create не падает
}
