package auth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// testModePoll — интервал чтения отметки в тестах (как ROUTER_AUTH_MODE_POLL стенда, 200 мс).
const testModePoll = 200 * time.Millisecond

// setSleep подменяет паузу экземпляра в тестах (без реальных задержек).
func (g *ReplayGuard) setSleep(f func(ctx context.Context, d time.Duration) error) {
	g.sleep = f
}

// eventLog — общий журнал порядка вызовов теста (отметка, резерв, пауза).
type eventLog struct {
	mu sync.Mutex
	ev []string
}

func (l *eventLog) add(s string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ev = append(l.ev, s)
}

func (l *eventLog) list() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.ev...)
}

// indexOf — позиция первого вхождения события в журнале; -1, если его не было.
func (l *eventLog) indexOf(s string) int {
	for i, e := range l.list() {
		if e == s {
			return i
		}
	}
	return -1
}

// fakeModes — заглушка отметки режима: pg_until по часам теста, строки нет до первой записи.
type fakeModes struct {
	mu        sync.Mutex
	clock     *fakeClock
	log       *eventLog
	hasRow    bool
	until     time.Time
	down      bool
	activates []time.Duration
	reads     int
}

func (m *fakeModes) Activate(_ context.Context, ttl time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.activates = append(m.activates, ttl)
	if m.down {
		return errors.New(errStoreDown)
	}
	u := m.clock.Now().Add(ttl)
	if !m.hasRow || u.After(m.until) {
		m.until = u
	}
	m.hasRow = true
	m.log.add("activate")
	return nil
}

func (m *fakeModes) Active(_ context.Context) (bool, time.Duration, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reads++
	if m.down {
		return false, 0, errors.New(errStoreDown)
	}
	if !m.hasRow {
		return false, 0, nil
	}
	now := m.clock.Now()
	if m.until.After(now) {
		return true, m.until.Sub(now), nil
	}
	return false, 0, nil
}

// setUntil — отметка в «PostgreSQL» уже записана (другим экземпляром) до момента t.
func (m *fakeModes) setUntil(t time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hasRow = true
	m.until = t
}

func (m *fakeModes) setDown(v bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.down = v
}

func (m *fakeModes) activateTTLs() []time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]time.Duration(nil), m.activates...)
}

func (m *fakeModes) readCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.reads
}

// loggedStore — хранилище резерва, которое пишет свой вызов в общий журнал (порядок относительно паузы и отметки).
type loggedStore struct {
	ReplayStore
	name string
	log  *eventLog
}

func (s loggedStore) Remember(ctx context.Context, routerID, sig string, ttl time.Duration) (bool, error) {
	s.log.add(s.name + ".remember")
	return s.ReplayStore.Remember(ctx, routerID, sig, ttl)
}

// guardFixture — ReplayGuard над заглушками: Redis, резерв PostgreSQL, отметка режима, часы теста, пауза-рекордер.
type guardFixture struct {
	clock *fakeClock
	redis *fakeReplayStore
	pg    *fakeReplayStore
	modes *fakeModes
	log   *eventLog
	guard *ReplayGuard

	mu     sync.Mutex
	sleeps []time.Duration
}

func newGuardFixture(t *testing.T) *guardFixture {
	t.Helper()
	clock := &fakeClock{t: time.Unix(1798000000, 0)}
	log := &eventLog{}
	f := &guardFixture{
		clock: clock,
		redis: newFakeStore("redis", clock),
		pg:    newFakeStore("postgres", clock),
		modes: &fakeModes{clock: clock, log: log},
		log:   log,
	}
	f.guard = NewReplayGuard(ReplayConfig{TTL: replayTTL, ModePoll: testModePoll},
		f.redis, loggedStore{ReplayStore: f.pg, name: "pg", log: log}, f.modes, clock,
		&fakeReplayMetrics{got: map[string]int{}}, slog.New(slog.NewJSONHandler(discardWriter{}, nil)))
	f.guard.setSleep(func(_ context.Context, d time.Duration) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.sleeps = append(f.sleeps, d)
		f.log.add("sleep")
		return nil
	})
	return f
}

func (f *guardFixture) sleepList() []time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]time.Duration(nil), f.sleeps...)
}

// check — проверка подписи роутера router-1 (одноразовость, без метаданных).
func (f *guardFixture) check(sig string) error {
	return f.guard.Check(context.Background(), routerTestID, sig)
}

// modeOn — отметка записана и действует ещё на полный срок записи.
func (f *guardFixture) modeOn() {
	f.modes.setUntil(f.clock.Now().Add(replayTTL + 2*testModePoll))
}

// readMode — фоновое чтение отметки (как RefreshMode в цикле экземпляра).
func (f *guardFixture) readMode() {
	f.guard.RefreshMode(context.Background())
}

// T059 (FR-018, R27): отметка режима PostgreSQL общая для экземпляров и читается из хранилища, а не из памяти.

// Отметка до записи в резерв: при ошибке Redis сначала Activate с TTL + 2 × ROUTER_AUTH_MODE_POLL, потом резерв.
func TestReplayGuard_givenModeOff_whenRedisErrorAndCheck_thenActivateBeforeReserveWithTTL(t *testing.T) {
	f := newGuardFixture(t)
	f.readMode() // отметки нет: режим выключен
	f.redis.setDown(true)

	if err := f.check("sig-1"); err != nil {
		t.Fatalf("подпись при сбое Redis должна быть принята через PostgreSQL: %v", err)
	}
	got := f.modes.activateTTLs()
	if len(got) != 1 || got[0] != replayTTL+2*testModePoll {
		t.Fatalf("вызовы Activate = %v, ожидался один вызов с TTL %v", got, replayTTL+2*testModePoll)
	}
	ia, ip := f.log.indexOf("activate"), f.log.indexOf("pg.remember")
	if ia < 0 || ip < 0 || ia > ip {
		t.Fatalf("порядок вызовов %v: отметка должна идти до записи в резерв", f.log.list())
	}
}

// Пауза 1,5 × интервал после записи отметки, если режим был выключен; запись в резерв — после паузы.
func TestReplayGuard_givenModeOff_whenRedisErrorAndCheck_thenPauseOneAndHalfPollAfterActivate(t *testing.T) {
	f := newGuardFixture(t)
	f.readMode()
	f.redis.setDown(true)

	if err := f.check("sig-1"); err != nil {
		t.Fatalf("неожиданная ошибка: %v", err)
	}
	if got := f.sleepList(); len(got) != 1 || got[0] != testModePoll*3/2 {
		t.Fatalf("паузы = %v, ожидалась одна пауза %v", got, testModePoll*3/2)
	}
	ia, is, ip := f.log.indexOf("activate"), f.log.indexOf("sleep"), f.log.indexOf("pg.remember")
	if !(ia >= 0 && ia < is && is < ip) {
		t.Fatalf("порядок вызовов %v: ожидалось activate → sleep → pg.remember", f.log.list())
	}
}

// Режим уже включён (прочитан активным): паузы нет.
func TestReplayGuard_givenModeOn_whenRedisError_thenNoPause(t *testing.T) {
	f := newGuardFixture(t)
	f.modeOn()
	f.readMode()
	f.redis.setDown(true)

	if err := f.check("sig-1"); err != nil {
		t.Fatalf("неожиданная ошибка: %v", err)
	}
	if got := f.sleepList(); len(got) != 0 {
		t.Fatalf("при включённом режиме паузы быть не должно: %v", got)
	}
	if f.pg.callCount() != 1 {
		t.Fatalf("вызовов резерва PostgreSQL %d, ожидался 1", f.pg.callCount())
	}
}

// T081 (F-B2-1, FR-018): режим «включён» без прочитанной отметки (до первого чтения, при трёх интервалах без чтения) не
// означает, что отметку видят остальные экземпляры: пауза после записи отметки нужна и в этих состояниях.

func TestReplayGuard_givenNoReadYet_whenRedisError_thenPauseAfterActivateBeforeReserve(t *testing.T) {
	f := newGuardFixture(t) // чтения отметки не было
	f.redis.setDown(true)

	if err := f.check("sig-1"); err != nil {
		t.Fatalf("неожиданная ошибка: %v", err)
	}
	if got := f.sleepList(); len(got) != 1 || got[0] != testModePoll*3/2 {
		t.Fatalf("паузы = %v, ожидалась одна пауза %v: отметку ещё не видят остальные экземпляры", got, testModePoll*3/2)
	}
	ia, is, ip := f.log.indexOf("activate"), f.log.indexOf("sleep"), f.log.indexOf("pg.remember")
	if !(ia >= 0 && ia < is && is < ip) {
		t.Fatalf("порядок вызовов %v: ожидалось activate → sleep → pg.remember", f.log.list())
	}
}

func TestReplayGuard_givenStaleRead_whenRedisError_thenPauseAfterActivate(t *testing.T) {
	f := newGuardFixture(t)
	f.readMode()
	f.clock.Advance(3*testModePoll + time.Millisecond) // три интервала без успешного чтения: режим включён по умолчанию
	f.redis.setDown(true)

	if err := f.check("sig-1"); err != nil {
		t.Fatalf("неожиданная ошибка: %v", err)
	}
	if got := f.sleepList(); len(got) != 1 || got[0] != testModePoll*3/2 {
		t.Fatalf("паузы = %v, ожидалась одна пауза %v", got, testModePoll*3/2)
	}
}

// Пауза отслужена один раз: следующая запись отметки тем же экземпляром (раз в ModePoll) паузы не повторяет.
func TestReplayGuard_givenNoReadYet_whenSecondActivateAfterPoll_thenNoSecondPause(t *testing.T) {
	f := newGuardFixture(t)
	f.redis.setDown(true)

	if err := f.check("sig-1"); err != nil {
		t.Fatalf("неожиданная ошибка: %v", err)
	}
	f.clock.Advance(2 * testModePoll) // фальшивая пауза часы не двигает: уходим за readyAt первой записи (1,5 × ModePoll)
	if err := f.check("sig-2"); err != nil {
		t.Fatalf("неожиданная ошибка: %v", err)
	}
	if got := f.sleepList(); len(got) != 1 {
		t.Fatalf("паузы = %v, ожидалась одна: вторая запись отметки паузу не повторяет", got)
	}
	if got := f.modes.activateTTLs(); len(got) != 2 {
		t.Fatalf("вызовов Activate %d, ожидалось 2 (продление отметки)", len(got))
	}
}

// Режим включён чтением отметки, Redis исправен и экземпляр не видел сбоя: подпись, известная
// только резерву PostgreSQL, отвергается (проверяются оба хранилища).
func TestReplayGuard_givenModeOnFromMark_whenRedisHealthyAndReplayOnlyInPostgres_thenRefused(t *testing.T) {
	f := newGuardFixture(t)
	f.modeOn()
	f.readMode()
	if _, err := f.pg.Remember(context.Background(), routerTestID, "sig-x", replayTTL); err != nil {
		t.Fatalf("подготовка резерва: %v", err)
	}

	err := f.check("sig-x")
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("повтор из резерва: код %v (%v), ожидался UNAUTHENTICATED", status.Code(err), err)
	}
	if f.pg.callCount() != 2 {
		t.Fatalf("вызовов резерва %d, ожидалось 2 (подготовка и проверка)", f.pg.callCount())
	}
	if f.redis.callCount() != 1 {
		t.Fatalf("вызовов Redis %d, ожидался 1", f.redis.callCount())
	}
}

// Режим выключен и Redis исправен: обращений к PostgreSQL нет (ни резерв, ни отметка); чтение отметки — только RefreshMode.
func TestReplayGuard_givenModeOff_whenRedisHealthy_thenNoPostgresCalls(t *testing.T) {
	f := newGuardFixture(t)
	f.readMode()
	for _, sig := range []string{"sig-a", "sig-b"} {
		if err := f.check(sig); err != nil {
			t.Fatalf("подпись %s: %v", sig, err)
		}
	}
	if f.pg.callCount() != 0 {
		t.Fatalf("вызовов резерва PostgreSQL %d, ожидалось 0", f.pg.callCount())
	}
	if n := len(f.modes.activateTTLs()); n != 0 {
		t.Fatalf("вызовов Activate %d, ожидалось 0", n)
	}
	if n := f.modes.readCount(); n != 1 {
		t.Fatalf("чтений отметки %d, ожидалось 1 (только RefreshMode)", n)
	}
}

// До первого чтения отметки режим включён: резерв PostgreSQL проверяется.
func TestReplayGuard_givenNoReadYet_whenRedisHealthy_thenModeOnAndReserveChecked(t *testing.T) {
	f := newGuardFixture(t)
	if err := f.check("sig-1"); err != nil {
		t.Fatalf("подпись: %v", err)
	}
	if f.pg.callCount() != 1 {
		t.Fatalf("вызовов резерва %d, ожидался 1: до первого чтения режим включён", f.pg.callCount())
	}
}

// Три интервала без успешного чтения: режим снова считается включённым; два интервала — ещё выключен.
func TestReplayGuard_givenInactiveReadLongAgo_whenStaleReads_thenModeOnAfterThreeIntervals(t *testing.T) {
	f := newGuardFixture(t)
	f.readMode()

	f.clock.Advance(2 * testModePoll)
	if err := f.check("sig-a"); err != nil {
		t.Fatalf("подпись через два интервала: %v", err)
	}
	if f.pg.callCount() != 0 {
		t.Fatalf("через два интервала без чтения режим не должен включаться: резерв вызван %d раз", f.pg.callCount())
	}

	f.clock.Advance(testModePoll + time.Millisecond)
	if err := f.check("sig-b"); err != nil {
		t.Fatalf("подпись через три интервала: %v", err)
	}
	if f.pg.callCount() != 1 {
		t.Fatalf("через три интервала без чтения режим включён: резерв вызван %d раз, ожидался 1", f.pg.callCount())
	}
}

// Отметка истекла по остатку (свежее чтение говорит «выключен»): режим выключен, обращений к PostgreSQL нет.
func TestReplayGuard_givenModeExpired_whenFreshReadInactive_thenModeOff(t *testing.T) {
	f := newGuardFixture(t)
	f.modes.setUntil(f.clock.Now().Add(5 * time.Second))
	f.readMode()

	f.clock.Advance(6 * time.Second)
	f.readMode()
	if err := f.check("sig-1"); err != nil {
		t.Fatalf("подпись: %v", err)
	}
	if f.pg.callCount() != 0 {
		t.Fatalf("истёкший режим: резерв вызван %d раз, ожидалось 0", f.pg.callCount())
	}
}

// Ошибка Activate при ошибке Redis: оба хранилища недоступны — UNAVAILABLE, резерв не трогается.
func TestReplayGuard_givenActivateFails_whenRedisError_thenUnavailable(t *testing.T) {
	f := newGuardFixture(t)
	f.readMode()
	f.redis.setDown(true)
	f.modes.setDown(true)

	err := f.check("sig-1")
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("код %v (%v), ожидался UNAVAILABLE", status.Code(err), err)
	}
	if f.pg.callCount() != 0 {
		t.Fatalf("резерв вызван %d раз после неудачной отметки, ожидалось 0", f.pg.callCount())
	}
}

// Параллельные проверки при выключенном режиме и ошибке Redis: одна запись отметки и одна общая пауза.
func TestReplayGuard_givenConcurrentChecks_whenModeOffAndRedisError_thenOneActivateAndSharedPause(t *testing.T) {
	f := newGuardFixture(t)
	f.readMode()
	f.redis.setDown(true)

	const n = 20
	errs := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs <- f.check(fmt.Sprintf("sig-%d", i))
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("параллельная подпись отвергнута: %v", err)
		}
	}
	if got := len(f.modes.activateTTLs()); got != 1 {
		t.Fatalf("вызовов Activate %d, ожидался 1", got)
	}
	sleeps := f.sleepList()
	if len(sleeps) != n {
		t.Fatalf("пауз %d, ожидалось %d (каждый вызов ждёт общий момент видимости)", len(sleeps), n)
	}
	for _, d := range sleeps {
		if d != testModePoll*3/2 {
			t.Fatalf("пауза %v, ожидалась %v", d, testModePoll*3/2)
		}
	}
	if f.pg.callCount() != n {
		t.Fatalf("вызовов резерва %d, ожидалось %d", f.pg.callCount(), n)
	}
}
