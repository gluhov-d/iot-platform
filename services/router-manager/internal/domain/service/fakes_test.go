package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/port"
)

// Заглушки портов для тестов сервиса. Хранилище ведёт себя как data-model.md: переходы — через model.

var (
	_ port.CommandStore = (*fakeStore)(nil)
	_ port.NegCache     = (*fakeCache)(nil)
	_ port.Metrics      = (*fakeMetrics)(nil)
	_ port.StuckStore   = (*fakeStuckStore)(nil)
	_ port.EventStore   = (*fakeEventStore)(nil)
	_ port.EventLog     = fakeEventLog{}
	_ port.Clock        = (*fakeClock)(nil)
	_ port.IDGenerator  = (*fakeIDs)(nil)
)

type fakeClock struct{ now time.Time }

func (c *fakeClock) Now() time.Time { return c.now }

type fakeIDs struct{ n int }

func (f *fakeIDs) NewID() (string, error) {
	f.n++
	return fmt.Sprintf("00000000-0000-7000-8000-%012d", f.n), nil
}

// fakeStore — хранилище команд в памяти. log общий с кэшем: порядок вызовов проверяется тестами.
type fakeStore struct {
	clock *fakeClock
	log   *[]string
	cmds  map[string]*model.Command
	order []string
	seq   int

	createErr, issueErr, getErr, findErr, cancelErr, reportErr, countsErr error
	counts                                            map[model.Status]int64

	// afterEmptyIssue — выполняется один раз после чтения «команды нет», до возврата из IssueNext.
	afterEmptyIssue func()
	// beforeReport — выполняется один раз перед условной записью итога.
	beforeReport func(commandID string)
}

func newFakeStore(clock *fakeClock, log *[]string) *fakeStore {
	return &fakeStore{clock: clock, log: log, cmds: map[string]*model.Command{}, counts: map[model.Status]int64{}}
}

func (s *fakeStore) note(op string) { *s.log = append(*s.log, "store."+op) }

func (s *fakeStore) Create(_ context.Context, cmd model.Command) (model.Command, bool, error) {
	s.note("create")
	if s.createErr != nil {
		return model.Command{}, false, s.createErr
	}
	for _, id := range s.order {
		c := s.cmds[id]
		if c.RouterID == cmd.RouterID && c.RequestID == cmd.RequestID {
			return *c, false, nil
		}
	}
	s.seq++
	cmd.CreatedAt = t0.Add(time.Duration(s.seq) * time.Second)
	cmd.Status = model.StatusNew
	c := cmd
	s.cmds[c.ID] = &c
	s.order = append(s.order, c.ID)
	return c, true, nil
}

func (s *fakeStore) IssueNext(_ context.Context, routerID string) (*model.Command, bool, error) {
	s.note("issue")
	if s.issueErr != nil {
		return nil, false, s.issueErr
	}
	var pending []*model.Command
	for _, id := range s.order {
		if c := s.cmds[id]; c.RouterID == routerID && c.Status == model.StatusNew {
			pending = append(pending, c)
		}
	}
	if len(pending) == 0 {
		if h := s.afterEmptyIssue; h != nil {
			s.afterEmptyIssue = nil
			h()
		}
		return nil, false, nil
	}
	sent, _ := pending[0].Issue(s.clock.now)
	*pending[0] = sent
	out := sent
	return &out, len(pending) > 1, nil
}

func (s *fakeStore) Get(_ context.Context, commandID string) (model.Command, error) {
	s.note("get")
	if s.getErr != nil {
		return model.Command{}, s.getErr
	}
	c, ok := s.cmds[commandID]
	if !ok {
		return model.Command{}, model.ErrNotFound
	}
	return *c, nil
}

func (s *fakeStore) FindByRequestID(_ context.Context, routerID, requestID string) (model.Command, error) {
	s.note("find")
	if s.findErr != nil {
		return model.Command{}, s.findErr
	}
	for _, id := range s.order {
		c := s.cmds[id]
		if c.RouterID == routerID && c.RequestID == requestID {
			return *c, nil
		}
	}
	return model.Command{}, model.ErrNotFound
}

func (s *fakeStore) Cancel(_ context.Context, commandID string) (model.Command, error) {
	s.note("cancel")
	if s.cancelErr != nil {
		return model.Command{}, s.cancelErr
	}
	c, ok := s.cmds[commandID]
	if !ok {
		return model.Command{}, model.ErrNotFound
	}
	if c.Status == model.StatusCancelled {
		return *c, nil
	}
	if c.Status != model.StatusNew || !c.SentAt.IsZero() {
		return model.Command{}, model.ErrAlreadyIssued
	}
	c.Status = model.StatusCancelled
	c.FinishedAt = s.clock.now
	return *c, nil
}

// Report — одна условная запись: итог пишется, только если команда SENT этого роутера; иначе — текущая запись.
func (s *fakeStore) Report(_ context.Context, routerID, commandID string, next model.Command) (bool, model.Command, error) {
	s.note("report")
	if s.reportErr != nil {
		return false, model.Command{}, s.reportErr
	}
	if h := s.beforeReport; h != nil {
		s.beforeReport = nil
		h(commandID)
	}
	c, ok := s.cmds[commandID]
	if !ok || c.RouterID != routerID {
		return false, model.Command{}, model.ErrNotFound
	}
	if c.Status != model.StatusSent {
		return false, *c, nil
	}
	c.Status = next.Status
	c.FailureReason = next.FailureReason
	c.ResultMessage = next.ResultMessage
	c.FinishedAt = s.clock.now
	return true, *c, nil
}

func (s *fakeStore) StatusCounts(_ context.Context) (map[model.Status]int64, error) {
	s.note("counts")
	if s.countsErr != nil {
		return nil, s.countsErr
	}
	return s.counts, nil
}

// fakeCache — негативный кэш с поколением; запись «нет команды» ставится по правилу Lua из data-model.md.
type fakeCache struct {
	log     *[]string
	gens    map[string]int
	empty   map[string]bool
	failOn  map[string]error // имя операции (has, gen, mark, bump) → ошибка
	markTTL time.Duration
	bumpTTL time.Duration
	calls   int
}

func newFakeCache(log *[]string) *fakeCache {
	return &fakeCache{log: log, gens: map[string]int{}, empty: map[string]bool{}, failOn: map[string]error{}}
}

func genString(n int) string {
	if n == 0 {
		return ""
	}
	return strconv.Itoa(n)
}

func (c *fakeCache) note(op string) error {
	c.calls++
	*c.log = append(*c.log, "cache."+op)
	return c.failOn[op]
}

func (c *fakeCache) Generation(_ context.Context, routerID string) (string, error) {
	if err := c.note("gen"); err != nil {
		return "", err
	}
	return genString(c.gens[routerID]), nil
}

func (c *fakeCache) HasEmpty(_ context.Context, routerID string) (bool, error) {
	if err := c.note("has"); err != nil {
		return false, err
	}
	return c.empty[routerID], nil
}

func (c *fakeCache) MarkEmptyIfGeneration(_ context.Context, routerID, gen string, ttl time.Duration) (bool, error) {
	if err := c.note("mark"); err != nil {
		return false, err
	}
	if genString(c.gens[routerID]) != gen {
		return false, nil
	}
	c.empty[routerID] = true
	c.markTTL = ttl
	return true, nil
}

func (c *fakeCache) BumpGeneration(_ context.Context, routerID string, ttl time.Duration) error {
	if err := c.note("bump"); err != nil {
		return err
	}
	c.gens[routerID]++
	delete(c.empty, routerID)
	c.bumpTTL = ttl
	return nil
}

type fakeMetrics struct {
	polls         map[string]int // «источник/результат»
	created       []model.CommandType
	dispatch      []time.Duration
	completion    map[model.Outcome]int
	completionDur []time.Duration
	stuck         []model.CommandType
	cacheErrs     map[string]int
	late          int
	byStatus      map[model.Status]int64
	pending       int64
}

func newFakeMetrics() *fakeMetrics {
	return &fakeMetrics{polls: map[string]int{}, completion: map[model.Outcome]int{}, cacheErrs: map[string]int{}}
}

func (m *fakeMetrics) Poll(source port.PollSource, result port.PollResult) {
	m.polls[string(source)+"/"+string(result)]++
}
func (m *fakeMetrics) CommandCreated(t model.CommandType) { m.created = append(m.created, t) }
func (m *fakeMetrics) DispatchObserved(d time.Duration)   { m.dispatch = append(m.dispatch, d) }
func (m *fakeMetrics) CompletionObserved(out model.Outcome, d time.Duration) {
	m.completion[out]++
	m.completionDur = append(m.completionDur, d)
}
func (m *fakeMetrics) CommandStuck(t model.CommandType)          { m.stuck = append(m.stuck, t) }
func (m *fakeMetrics) CacheError(op string)                      { m.cacheErrs[op]++ }
func (m *fakeMetrics) LateReport()                               { m.late++ }
func (m *fakeMetrics) CommandsByStatus(c map[model.Status]int64) { m.byStatus = c }
func (m *fakeMetrics) EventsPending(n int64)                     { m.pending = n }

type fakeStuckStore struct {
	rows          []model.StuckCommand
	failErr       error
	purged        int64
	purgeErr      error
	calls         []string
	gotTimeout    time.Duration
	gotBatch      int
	gotPurgeBatch int
}

func (s *fakeStuckStore) FailStuck(_ context.Context, timeout time.Duration, batch int) ([]model.StuckCommand, error) {
	s.calls = append(s.calls, "fail")
	s.gotTimeout, s.gotBatch = timeout, batch
	if s.failErr != nil {
		return nil, s.failErr
	}
	return s.rows, nil
}

func (s *fakeStuckStore) PurgeExpiredReplays(_ context.Context, batch int) (int64, error) {
	s.calls = append(s.calls, "purge")
	s.gotPurgeBatch = batch
	if s.purgeErr != nil {
		return 0, s.purgeErr
	}
	return s.purged, nil
}

// fakeEventStore — outbox: deliver вызывается с пачкой; подтверждение — только если deliver вернул nil.
type fakeEventStore struct {
	log        *[]string
	pending    []model.Event
	confirmErr error
	confirmed  []string
}

func (s *fakeEventStore) PublishPending(ctx context.Context, batch int, deliver func(context.Context, []model.Event) error) (int, error) {
	n := min(len(s.pending), batch)
	evs := append([]model.Event(nil), s.pending[:n]...)
	if err := deliver(ctx, evs); err != nil {
		return 0, err // откат: ничего не отмечено
	}
	*s.log = append(*s.log, "confirm")
	if s.confirmErr != nil {
		return 0, s.confirmErr
	}
	for _, ev := range evs {
		s.confirmed = append(s.confirmed, ev.ID)
	}
	s.pending = s.pending[n:]
	return n, nil
}

func (s *fakeEventStore) PendingEvents(_ context.Context) (int64, error) {
	return int64(len(s.pending)), nil
}

type fakeEventLog struct {
	log    *[]string
	failID string
}

func (l fakeEventLog) WriteStuck(_ context.Context, ev model.Event) error {
	*l.log = append(*l.log, "log:"+ev.ID)
	if ev.ID == l.failID {
		return errors.New("лог недоступен")
	}
	return nil
}

// memHandler — обработчик slog в памяти: тесты читают записи напрямую.
type memRecord struct {
	Level slog.Level
	Msg   string
	Attrs map[string]any
}

type memHandler struct{ recs *[]memRecord }

func (h memHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h memHandler) Handle(_ context.Context, r slog.Record) error {
	m := map[string]any{}
	r.Attrs(func(a slog.Attr) bool {
		m[a.Key] = a.Value.Any()
		return true
	})
	*h.recs = append(*h.recs, memRecord{Level: r.Level, Msg: r.Message, Attrs: m})
	return nil
}
func (h memHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h memHandler) WithGroup(string) slog.Handler      { return h }
