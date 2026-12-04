package auth

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

const (
	routerReportMethod = "/iotplatform.router.v1.RouterAgentService/ReportResult"
	routerPollMethod   = "/iotplatform.router.v1.RouterAgentService/PollCommand"
	routerTestID       = "router-1"
	routerTestCmdID    = "0190a7c4-7d3e-7b2a-9c1f-2e4d6a8b0c12"
	replayTTL          = 120 * time.Second
	errStoreDown       = "хранилище недоступно"
)

// fakeClock — часы теста: время двигает сам тест.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// fakeReplayStore — заглушка хранилища одноразовости: SET NX с TTL (Redis) или «вставить, если нет или истекло»
// (PostgreSQL); поведение одно, отличается только название. down — хранилище отвечает ошибкой.
type fakeReplayStore struct {
	name    string
	clock   *fakeClock
	mu      sync.Mutex
	down    bool
	calls   int
	entries map[string]time.Time
}

func newFakeStore(name string, clock *fakeClock) *fakeReplayStore {
	return &fakeReplayStore{name: name, clock: clock, entries: map[string]time.Time{}}
}

func (s *fakeReplayStore) Remember(_ context.Context, routerID, sig string, ttl time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.down {
		return false, errors.New(errStoreDown)
	}
	key := routerID + "|" + sig
	now := s.clock.Now()
	if exp, ok := s.entries[key]; ok && now.Before(exp) {
		return false, nil
	}
	s.entries[key] = now.Add(ttl)
	return true, nil
}

func (s *fakeReplayStore) setDown(v bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.down = v
}

func (s *fakeReplayStore) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// fakeReplayMetrics — заглушка интерфейса метрики router_manager_replay_checks_total{store,result}.
type fakeReplayMetrics struct {
	mu  sync.Mutex
	got map[string]int
}

func (m *fakeReplayMetrics) ReplayCheck(store, result string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.got[store+"/"+result]++
}

func (m *fakeReplayMetrics) count(store, result string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.got[store+"/"+result]
}

type routerHarness struct {
	clock   *fakeClock
	redis   *fakeReplayStore
	pg      *fakeReplayStore
	modes   *fakeModes
	metrics *fakeReplayMetrics
	keyring routerauth.Keyring
	guard   *ReplayGuard
	ic      grpc.UnaryServerInterceptor
}

// noSleep — пауза без задержки (тесты интерцептора не проверяют паузу; она проверена в replay_guard_test.go).
func noSleep(context.Context, time.Duration) error { return nil }

func newRouterHarness(t *testing.T) *routerHarness {
	t.Helper()
	clock := &fakeClock{t: time.Unix(1798000000, 0)}
	kr, err := routerauth.NewKeyring(map[string][]byte{"k1": []byte("master-material-1")}, "k1", 60*time.Second)
	if err != nil {
		t.Fatalf("NewKeyring: %v", err)
	}
	h := &routerHarness{
		clock:   clock,
		redis:   newFakeStore("redis", clock),
		pg:      newFakeStore("postgres", clock),
		modes:   &fakeModes{clock: clock, log: &eventLog{}},
		metrics: &fakeReplayMetrics{got: map[string]int{}},
		keyring: kr,
	}
	h.guard = NewReplayGuard(ReplayConfig{TTL: replayTTL, ModePoll: testModePoll}, h.redis, h.pg, h.modes, clock, h.metrics,
		slog.New(slog.NewJSONHandler(discardWriter{}, nil)))
	h.guard.setSleep(noSleep)
	h.guard.RefreshMode(context.Background()) // как при старте сервиса: отметки нет, режим выключен
	h.ic = NewRouterInterceptor(kr, h.guard, clock, slog.New(slog.NewJSONHandler(discardWriter{}, nil)))
	return h
}

// newInstance — второй экземпляр сервиса с теми же общими хранилищами (два экземпляра за балансировщиком).
func (h *routerHarness) newInstance() grpc.UnaryServerInterceptor {
	guard := NewReplayGuard(ReplayConfig{TTL: replayTTL, ModePoll: testModePoll}, h.redis, h.pg, h.modes, h.clock, h.metrics,
		slog.New(slog.NewJSONHandler(discardWriter{}, nil)))
	guard.setSleep(noSleep)
	guard.RefreshMode(context.Background())
	return NewRouterInterceptor(h.keyring, guard, h.clock, slog.New(slog.NewJSONHandler(discardWriter{}, nil)))
}

type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }

// signedPoll — метаданные подписанного PollCommand на текущее время часов.
func (h *routerHarness) signedPoll(t *testing.T) routerauth.Meta {
	t.Helper()
	m, err := h.keyring.Sign(routerauth.Call{FullMethod: routerPollMethod, RouterID: routerTestID}, h.clock.Now())
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	return m
}

func (h *routerHarness) signedReport(t *testing.T, body routerauth.Body) routerauth.Meta {
	t.Helper()
	m, err := h.keyring.Sign(routerauth.Call{FullMethod: routerReportMethod, RouterID: routerTestID, Body: body}, h.clock.Now())
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	return m
}

func metaContext(m routerauth.Meta) context.Context {
	md := metadata.Pairs(
		"x-router-id", m.RouterID,
		"x-router-ts", m.TS,
		"x-router-nonce", m.Nonce,
		"x-router-key-id", m.KeyID,
		"x-router-sig", m.Sig,
	)
	return metadata.NewIncomingContext(context.Background(), md)
}

// sendPoll отправляет PollCommand с метаданными m; возвращает, вызван ли обработчик, и ошибку перехватчика.
func (h *routerHarness) sendPoll(ic grpc.UnaryServerInterceptor, ctx context.Context) (bool, error) {
	called := false
	_, err := ic(ctx, &routerv1.PollCommandRequest{}, &grpc.UnaryServerInfo{FullMethod: routerPollMethod},
		func(context.Context, any) (any, error) {
			called = true
			return &routerv1.PollCommandResponse{}, nil
		})
	return called, err
}

func (h *routerHarness) sendReport(ic grpc.UnaryServerInterceptor, ctx context.Context, req *routerv1.ReportResultRequest) (bool, error) {
	called := false
	_, err := ic(ctx, req, &grpc.UnaryServerInfo{FullMethod: routerReportMethod},
		func(context.Context, any) (any, error) {
			called = true
			return &routerv1.ReportResultResponse{}, nil
		})
	return called, err
}

func expectCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("код %v (%v), ожидалось %v", got, err, want)
	}
}

func TestRouterInterceptor_ValidSignatureThenReplayRejected(t *testing.T) {
	h := newRouterHarness(t)
	m := h.signedPoll(t)

	called, err := h.sendPoll(h.ic, metaContext(m))
	if err != nil || !called {
		t.Fatalf("верная подпись: вызван=%v, ошибка=%v", called, err)
	}
	if h.redis.callCount() != 1 || h.pg.callCount() != 0 {
		t.Fatalf("обычный режим: вызовов Redis=%d PostgreSQL=%d, ожидалось 1 и 0", h.redis.callCount(), h.pg.callCount())
	}
	// Правка 2 (FR-022): значение результата проверки — «accepted».
	if h.metrics.count("redis", "accepted") != 1 {
		t.Fatalf("метрика redis/accepted = %d, ожидалось 1", h.metrics.count("redis", "accepted"))
	}

	called, err = h.sendPoll(h.ic, metaContext(m))
	expectCode(t, err, codes.Unauthenticated)
	if called {
		t.Fatal("повтор принятой подписи: обработчик вызван")
	}
	if h.metrics.count("redis", "replay") != 1 {
		t.Fatalf("метрика redis/replay = %d, ожидалось 1", h.metrics.count("redis", "replay"))
	}
	if h.pg.callCount() != 0 {
		t.Fatalf("повтор в обычном режиме не должен трогать PostgreSQL: вызовов %d", h.pg.callCount())
	}
}

func TestRouterInterceptor_ReplayAcrossInstancesRejected(t *testing.T) {
	h := newRouterHarness(t)
	m := h.signedPoll(t)
	if _, err := h.sendPoll(h.ic, metaContext(m)); err != nil {
		t.Fatalf("первый экземпляр: %v", err)
	}
	second := h.newInstance()
	_, err := h.sendPoll(second, metaContext(m))
	expectCode(t, err, codes.Unauthenticated)
}

func TestRouterInterceptor_RedisErrorFallsBackToPostgres(t *testing.T) {
	h := newRouterHarness(t)
	h.redis.setDown(true)
	m := h.signedPoll(t)

	called, err := h.sendPoll(h.ic, metaContext(m))
	if err != nil || !called {
		t.Fatalf("Redis недоступен, PostgreSQL принимает: вызван=%v, ошибка=%v", called, err)
	}
	if h.pg.callCount() != 1 {
		t.Fatalf("вызовов PostgreSQL %d, ожидалась 1", h.pg.callCount())
	}
	if h.metrics.count("redis", "error") != 1 || h.metrics.count("postgres", "accepted") != 1 {
		t.Fatalf("метрики: %v", h.metrics.got)
	}
}

func TestRouterInterceptor_PostgresModeRejectsReplayKnownOnlyToPostgres(t *testing.T) {
	h := newRouterHarness(t)
	h.redis.setDown(true)
	m := h.signedPoll(t)
	if _, err := h.sendPoll(h.ic, metaContext(m)); err != nil {
		t.Fatalf("принятие через PostgreSQL во время сбоя: %v", err)
	}

	// Redis восстановился через 10 с; режим PostgreSQL ещё действует (120 с после ошибки).
	h.clock.Advance(10 * time.Second)
	h.redis.setDown(false)
	called, err := h.sendPoll(h.ic, metaContext(m))
	expectCode(t, err, codes.Unauthenticated)
	if called {
		t.Fatal("подпись, принятая через PostgreSQL, прошла повторно через восстановленный Redis")
	}
	if h.metrics.count("postgres", "replay") != 1 {
		t.Fatalf("метрика postgres/replay = %d, ожидалось 1", h.metrics.count("postgres", "replay"))
	}
}

func TestRouterInterceptor_PostgresModeChecksBothStores(t *testing.T) {
	h := newRouterHarness(t)
	h.redis.setDown(true)
	first := h.signedPoll(t)
	if _, err := h.sendPoll(h.ic, metaContext(first)); err != nil {
		t.Fatalf("принятие при сбое Redis: %v", err)
	}
	h.clock.Advance(10 * time.Second)
	h.redis.setDown(false)

	redisBefore, pgBefore := h.redis.callCount(), h.pg.callCount()
	fresh := h.signedPoll(t)
	if _, err := h.sendPoll(h.ic, metaContext(fresh)); err != nil {
		t.Fatalf("новая подпись в режиме PostgreSQL: %v", err)
	}
	if h.redis.callCount() != redisBefore+1 || h.pg.callCount() != pgBefore+1 {
		t.Fatalf("в режиме PostgreSQL вызовы Redis %d→%d, PostgreSQL %d→%d; ожидалось +1 и +1",
			redisBefore, h.redis.callCount(), pgBefore, h.pg.callCount())
	}
}

// TestRouterInterceptor_ModeLastsReplayTTLAfterLastRedisError: режим PostgreSQL длится ROUTER_AUTH_REPLAY_TTL
// после ПОСЛЕДНЕЙ ошибки Redis. Первая ошибка в t0, вторая — в t0+100 с (принята подпись B через PostgreSQL).
// В t0+150 с Redis снова отвечает, но B в нём неизвестна: повтор отвергает только режим PostgreSQL.
func TestRouterInterceptor_ModeLastsReplayTTLAfterLastRedisError(t *testing.T) {
	h := newRouterHarness(t)
	h.redis.setDown(true)
	if _, err := h.sendPoll(h.ic, metaContext(h.signedPoll(t))); err != nil {
		t.Fatalf("принятие при первой ошибке Redis: %v", err)
	}
	h.clock.Advance(100 * time.Second)
	b := h.signedPoll(t)
	if _, err := h.sendPoll(h.ic, metaContext(b)); err != nil {
		t.Fatalf("принятие при второй ошибке Redis: %v", err)
	}
	h.clock.Advance(50 * time.Second) // t0+150: после первой ошибки прошло больше 120 с
	h.redis.setDown(false)
	called, err := h.sendPoll(h.ic, metaContext(b))
	expectCode(t, err, codes.Unauthenticated)
	if called {
		t.Fatal("повтор подписи, принятой через PostgreSQL после второй ошибки, прошёл: режим не продлён")
	}
}

func TestRouterInterceptor_ReplayAfterWindowRejectedByTime(t *testing.T) {
	h := newRouterHarness(t)
	h.redis.setDown(true)
	m := h.signedPoll(t)
	if _, err := h.sendPoll(h.ic, metaContext(m)); err != nil {
		t.Fatalf("принятие при сбое Redis: %v", err)
	}
	// Режим PostgreSQL истёк (121 с), окно подписи ±60 с тоже: повтор отвергается временем.
	h.clock.Advance(121 * time.Second)
	h.redis.setDown(false)
	called, err := h.sendPoll(h.ic, metaContext(m))
	expectCode(t, err, codes.Unauthenticated)
	if called {
		t.Fatal("повтор после окна прошёл")
	}
}

func TestRouterInterceptor_BothStoresDownIsUnavailable(t *testing.T) {
	h := newRouterHarness(t)
	h.redis.setDown(true)
	h.pg.setDown(true)
	m := h.signedPoll(t)
	called, err := h.sendPoll(h.ic, metaContext(m))
	expectCode(t, err, codes.Unavailable)
	if called {
		t.Fatal("при недоступных хранилищах обработчик вызван")
	}
}

func TestRouterInterceptor_PostgresDownInModeRedisAnswersAccepts(t *testing.T) {
	h := newRouterHarness(t)
	h.redis.setDown(true)
	if _, err := h.sendPoll(h.ic, metaContext(h.signedPoll(t))); err != nil {
		t.Fatalf("принятие через PostgreSQL: %v", err)
	}
	h.clock.Advance(5 * time.Second)
	h.redis.setDown(false)
	h.pg.setDown(true)
	called, err := h.sendPoll(h.ic, metaContext(h.signedPoll(t)))
	if err != nil || !called {
		t.Fatalf("PostgreSQL недоступен в режиме PostgreSQL, Redis ответил «впервые»: вызван=%v, ошибка=%v", called, err)
	}
}

func TestRouterInterceptor_InvalidSignatureIsNotWrittenToAnyStore(t *testing.T) {
	tests := []struct {
		name string
		meta func(h *routerHarness, m routerauth.Meta) (routerauth.Meta, *routerv1.ReportResultRequest)
	}{
		{
			name: "подпись другим мастер-ключом",
			meta: func(h *routerHarness, m routerauth.Meta) (routerauth.Meta, *routerv1.ReportResultRequest) {
				other, _ := routerauth.NewKeyring(map[string][]byte{"k1": []byte("other-master")}, "k1", time.Minute)
				forged, _ := other.Sign(routerauth.Call{FullMethod: routerPollMethod, RouterID: routerTestID}, h.clock.Now())
				return forged, nil
			},
		},
		{
			name: "метаданных нет",
			meta: func(h *routerHarness, m routerauth.Meta) (routerauth.Meta, *routerv1.ReportResultRequest) {
				return routerauth.Meta{}, nil
			},
		},
		{
			name: "устаревшая временная метка",
			meta: func(h *routerHarness, m routerauth.Meta) (routerauth.Meta, *routerv1.ReportResultRequest) {
				old, _ := h.keyring.Sign(routerauth.Call{FullMethod: routerPollMethod, RouterID: routerTestID}, h.clock.Now().Add(-61*time.Second))
				return old, nil
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newRouterHarness(t)
			m, _ := tt.meta(h, h.signedPoll(t))
			_, err := h.sendPoll(h.ic, metaContext(m))
			expectCode(t, err, codes.Unauthenticated)
			if h.redis.callCount() != 0 || h.pg.callCount() != 0 {
				t.Fatalf("неверная подпись записана: Redis=%d PostgreSQL=%d вызовов", h.redis.callCount(), h.pg.callCount())
			}
		})
	}
}

// TestRouterInterceptor_TamperedBodyRejectedAndNotStored — подмена outcome/message/command_id после подписи.
func TestRouterInterceptor_TamperedBodyRejectedAndNotStored(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(req *routerv1.ReportResultRequest)
	}{
		{"подмена command_id", func(r *routerv1.ReportResultRequest) { r.CommandId = "0190a7c4-7d3e-7b2a-9c1f-2e4d6a8b0c13" }},
		{"подмена outcome", func(r *routerv1.ReportResultRequest) { r.Outcome = routerv1.CommandOutcome_COMMAND_OUTCOME_FAILED }},
		{"подмена message", func(r *routerv1.ReportResultRequest) { r.Message = "подменено" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newRouterHarness(t)
			signed := &routerv1.ReportResultRequest{
				CommandId: routerTestCmdID,
				Outcome:   routerv1.CommandOutcome_COMMAND_OUTCOME_SUCCESS,
				Message:   "готово",
			}
			m := h.signedReport(t, routerauth.Body{
				CommandID: signed.CommandId, Outcome: signed.Outcome.String(), Message: signed.Message,
			})
			tampered := &routerv1.ReportResultRequest{CommandId: signed.CommandId, Outcome: signed.Outcome, Message: signed.Message}
			tt.mutate(tampered)

			called, err := h.sendReport(h.ic, metaContext(m), tampered)
			expectCode(t, err, codes.Unauthenticated)
			if called {
				t.Fatal("изменённое тело принято")
			}
			if h.redis.callCount() != 0 || h.pg.callCount() != 0 {
				t.Fatalf("изменённая подпись записана в хранилище: Redis=%d PostgreSQL=%d", h.redis.callCount(), h.pg.callCount())
			}
		})
	}
}

func TestRouterInterceptor_ReportResultOriginalBodyAccepted(t *testing.T) {
	h := newRouterHarness(t)
	req := &routerv1.ReportResultRequest{
		CommandId: routerTestCmdID,
		Outcome:   routerv1.CommandOutcome_COMMAND_OUTCOME_SUCCESS,
		Message:   "готово",
	}
	m := h.signedReport(t, routerauth.Body{CommandID: req.CommandId, Outcome: req.Outcome.String(), Message: req.Message})
	called, err := h.sendReport(h.ic, metaContext(m), req)
	if err != nil || !called {
		t.Fatalf("исходное тело: вызван=%v, ошибка=%v", called, err)
	}
}

func TestRouterInterceptor_PassesRouterIDToHandler(t *testing.T) {
	h := newRouterHarness(t)
	var got string
	_, err := h.ic(metaContext(h.signedPoll(t)), &routerv1.PollCommandRequest{}, &grpc.UnaryServerInfo{FullMethod: routerPollMethod},
		func(ctx context.Context, _ any) (any, error) {
			got, _ = RouterIDFromContext(ctx)
			return &routerv1.PollCommandResponse{}, nil
		})
	if err != nil {
		t.Fatalf("PollCommand: %v", err)
	}
	if got != routerTestID {
		t.Fatalf("router_id в контексте = %q, ожидалось %q", got, routerTestID)
	}
}

func TestRouterInterceptor_SkipsAdminMethods(t *testing.T) {
	h := newRouterHarness(t)
	called := false
	_, err := h.ic(context.Background(), &routerv1.CreateCommandRequest{},
		&grpc.UnaryServerInfo{FullMethod: "/iotplatform.router.v1.RouterAdminService/CreateCommand"},
		func(context.Context, any) (any, error) {
			called = true
			return nil, nil
		})
	if err != nil || !called {
		t.Fatalf("метод администратора не должен проверяться подписью роутера: вызван=%v, ошибка=%v", called, err)
	}
}
