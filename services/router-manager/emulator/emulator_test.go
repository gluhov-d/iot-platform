package emulator_test

import (
	"context"
	"io"
	"log/slog"
	"math"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/gluhov-d/iot-platform/services/router-manager/emulator"
	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

// Тестовый мастер-ключ: только для тестов, не ключ стенда.
const testKeyID = "test-k1"

var testMaster = []byte("тестовый-мастер-ключ-только-для-unit-тестов")

const (
	pollFullMethod   = "/iotplatform.router.v1.RouterAgentService/PollCommand"
	reportFullMethod = "/iotplatform.router.v1.RouterAgentService/ReportResult"
)

func testKeyring(t *testing.T) routerauth.Keyring {
	t.Helper()
	kr, err := routerauth.NewKeyring(map[string][]byte{testKeyID: testMaster}, testKeyID, time.Minute)
	if err != nil {
		t.Fatalf("NewKeyring: %v", err)
	}
	return kr
}

// report — что заглушка получила в ReportResult (тело уже проверено подписью).
type report struct {
	routerID  string
	commandID string
	outcome   routerv1.CommandOutcome
	message   string
	at        time.Time
}

// delivery — момент выдачи команды роутеру.
type delivery struct {
	routerID  string
	commandID string
	at        time.Time
}

// stub — заглушка RouterAgentService: выдаёт команды из очередей по роутерам, проверяет подпись настоящим
// routerauth.Keyring.Verify и считает вызовы.
type stub struct {
	routerv1.UnimplementedRouterAgentServiceServer
	kr routerauth.Keyring

	mu         sync.Mutex
	queues     map[string][]*routerv1.RouterCommand
	polls      int
	nonces     map[string]int
	verifyFail int
	delivered  []delivery
	reports    []report
	reportByID map[string]int
}

func newStub(kr routerauth.Keyring, queues map[string][]*routerv1.RouterCommand) *stub {
	return &stub{kr: kr, queues: queues, nonces: map[string]int{}, reportByID: map[string]int{}}
}

// verify — проверка подписи настоящим Keyring; при отказе — UNAUTHENTICATED и счётчик.
func (s *stub) verify(ctx context.Context, method string, body routerauth.Body) (string, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	get := func(key string) string {
		vals := md.Get(key)
		if len(vals) != 1 {
			return ""
		}
		return vals[0]
	}
	meta := routerauth.Meta{
		RouterID: get(routerauth.HeaderRouterID),
		TS:       get(routerauth.HeaderTS),
		Nonce:    get(routerauth.HeaderNonce),
		KeyID:    get(routerauth.HeaderKeyID),
		Sig:      get(routerauth.HeaderSig),
	}
	call := routerauth.Call{FullMethod: method, RouterID: meta.RouterID, Body: body}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.kr.Verify(call, meta, time.Now()); err != nil {
		s.verifyFail++
		return "", status.Error(codes.Unauthenticated, "unauthenticated")
	}
	s.nonces[meta.Nonce]++
	return meta.RouterID, nil
}

func (s *stub) PollCommand(ctx context.Context, _ *routerv1.PollCommandRequest) (*routerv1.PollCommandResponse, error) {
	routerID, err := s.verify(ctx, pollFullMethod, routerauth.Body{})
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.polls++
	q := s.queues[routerID]
	if len(q) == 0 {
		return &routerv1.PollCommandResponse{}, nil
	}
	cmd := q[0]
	s.queues[routerID] = q[1:]
	s.delivered = append(s.delivered, delivery{routerID: routerID, commandID: cmd.GetCommandId(), at: time.Now()})
	return &routerv1.PollCommandResponse{Command: cmd, MorePending: len(s.queues[routerID]) > 0}, nil
}

func (s *stub) ReportResult(ctx context.Context, req *routerv1.ReportResultRequest) (*routerv1.ReportResultResponse, error) {
	body := routerauth.Body{
		CommandID: req.GetCommandId(),
		Outcome:   req.GetOutcome().String(),
		Message:   req.GetMessage(),
	}
	routerID, err := s.verify(ctx, reportFullMethod, body)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reportByID[req.GetCommandId()]++
	s.reports = append(s.reports, report{
		routerID:  routerID,
		commandID: req.GetCommandId(),
		outcome:   req.GetOutcome(),
		message:   req.GetMessage(),
		at:        time.Now(),
	})
	return &routerv1.ReportResultResponse{Applied: true}, nil
}

// snapshot — копии счётчиков под замком.
func (s *stub) snapshot() (polls, verifyFail, reported int, delivered []delivery, reports []report, nonces map[string]int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d := append([]delivery(nil), s.delivered...)
	r := append([]report(nil), s.reports...)
	n := make(map[string]int, len(s.nonces))
	for k, v := range s.nonces {
		n[k] = v
	}
	return s.polls, s.verifyFail, len(s.reports), d, r, n
}

// startBufconn поднимает заглушку на bufconn и возвращает клиент; соединение закрывается при завершении теста.
func startBufconn(t *testing.T, s *stub) routerv1.RouterAgentServiceClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	routerv1.RegisterRouterAgentServiceServer(srv, s)
	go func() { _ = srv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		srv.Stop()
	})
	return routerv1.NewRouterAgentServiceClient(conn)
}

// queuesFor строит очереди: routers роутеров по perRouter команд, идентификаторы уникальны.
func queuesFor(prefix string, routers, perRouter int) map[string][]*routerv1.RouterCommand {
	q := make(map[string][]*routerv1.RouterCommand, routers)
	for r := 1; r <= routers; r++ {
		id := prefix + strconv.Itoa(r)
		for c := 0; c < perRouter; c++ {
			q[id] = append(q[id], &routerv1.RouterCommand{
				CommandId: id + "-cmd-" + strconv.Itoa(c),
				Type:      routerv1.CommandType_COMMAND_TYPE_REBOOT,
			})
		}
	}
	return q
}

// runFleet запускает флот в фоне; возвращает канал завершения Run и отмену.
func runFleet(t *testing.T, client routerv1.RouterAgentServiceClient, kr routerauth.Keyring, set emulator.Settings, m *emulator.Metrics) (context.CancelFunc, <-chan error) {
	t.Helper()
	fleet, err := emulator.NewFleet(client, kr, set, m, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewFleet: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- fleet.Run(ctx) }()
	t.Cleanup(cancel)
	return cancel, done
}

// waitFor ждёт условие до срока; по истечении — провал теста.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("срок ожидания истёк: %s", what)
}

// counterSum суммирует значения счётчика метрики по всем сериям с совпадающими метками (label=value, пусто — все).
func counterSum(t *testing.T, reg *prometheus.Registry, name, label, value string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	var sum float64
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			if label != "" {
				ok := false
				for _, lp := range m.GetLabel() {
					if lp.GetName() == label && lp.GetValue() == value {
						ok = true
					}
				}
				if !ok {
					continue
				}
			}
			sum += m.GetCounter().GetValue()
		}
	}
	return sum
}

// TestFleet_FailureAndSilentRatesWithin5Percent: 20 роутеров × 50 команд = 1000; доли считаются по всем командам.
func TestFleet_FailureAndSilentRatesWithin5Percent(t *testing.T) {
	const total = 1000
	const failureRate, silentRate = 0.1, 0.05
	kr := testKeyring(t)
	s := newStub(kr, queuesFor("emu-router-", 20, 50))
	client := startBufconn(t, s)
	m := emulator.NewMetrics()

	set := emulator.Settings{CallTimeout: 5 * time.Second,
		Routers: 20, Prefix: "emu-router-", PollInterval: time.Hour, StartJitter: 0,
		ExecDelay: 0, FailureRate: failureRate, SilentRate: silentRate, Seed: 42,
	}
	_, _ = runFleet(t, client, kr, set, m)

	waitFor(t, 20*time.Second, "1000 команд выданы и обработаны", func() bool {
		_, _, reported, delivered, _, _ := s.snapshot()
		silent := counterSum(t, m.Registry(), "router_emulator_silent_total", "", "")
		// Заглушка видит ответ раньше, чем вызов возвращается эмулятору и растёт его счётчик: ждём и счётчик
		counted := counterSum(t, m.Registry(), "router_emulator_reports_total", "", "")
		return len(delivered) == total && float64(reported)+silent == total && counted == float64(reported)
	})

	_, verifyFail, reported, delivered, reports, nonces := s.snapshot()
	if verifyFail != 0 {
		t.Fatalf("заглушка отклонила подпись %d раз(а): подпись эмулятора не совпала с Keyring.Verify", verifyFail)
	}
	seen := map[string]bool{}
	for _, d := range delivered {
		if seen[d.commandID] {
			t.Fatalf("команда %s выдана дважды", d.commandID)
		}
		seen[d.commandID] = true
	}
	if len(delivered) != total {
		t.Fatalf("выдано команд %d, ожидалось %d", len(delivered), total)
	}

	failed := 0
	for _, r := range reports {
		if r.outcome == routerv1.CommandOutcome_COMMAND_OUTCOME_FAILED {
			failed++
		}
	}
	failedFrac := float64(failed) / total
	silentFrac := float64(total-reported) / total
	if math.Abs(failedFrac-failureRate) > 0.05 {
		t.Errorf("доля отказов %.3f, ожидалось %.2f ±0.05", failedFrac, failureRate)
	}
	if math.Abs(silentFrac-silentRate) > 0.05 {
		t.Errorf("доля молчания %.3f, ожидалось %.2f ±0.05", silentFrac, silentRate)
	}

	// Каждый вызов с новым nonce (R17): число уникальных nonce равно числу вызовов.
	calls := 0
	for _, c := range nonces {
		calls += c
	}
	if len(nonces) != calls {
		t.Errorf("nonce повторился: уникальных %d из %d вызовов", len(nonces), calls)
	}

	if got := counterSum(t, m.Registry(), "router_emulator_commands_total", "", ""); got != total {
		t.Errorf("router_emulator_commands_total = %v, ожидалось %d", got, total)
	}
	if got := counterSum(t, m.Registry(), "router_emulator_reports_total", "outcome", "failed"); got != float64(failed) {
		t.Errorf("router_emulator_reports_total{outcome=failed} = %v, ожидалось %d", got, failed)
	}
}

// TestRouter_PollsImmediatelyWhenMorePending: интервал опроса — час; при more_pending следующий опрос сразу.
func TestRouter_PollsImmediatelyWhenMorePending(t *testing.T) {
	kr := testKeyring(t)
	s := newStub(kr, queuesFor("solo-", 1, 5))
	client := startBufconn(t, s)
	m := emulator.NewMetrics()
	_, _ = runFleet(t, client, kr, emulator.Settings{CallTimeout: 5 * time.Second,
		Routers: 1, Prefix: "solo-", PollInterval: time.Hour, Seed: 1,
	}, m)

	waitFor(t, 5*time.Second, "5 команд пачки получены без ожидания интервала", func() bool {
		_, _, _, delivered, _, _ := s.snapshot()
		return len(delivered) == 5
	})
}

// TestRouter_SilentRouterGetsCommandAndNeverReports: молчащий роутер команду получает и ReportResult не вызывает.
func TestRouter_SilentRouterGetsCommandAndNeverReports(t *testing.T) {
	kr := testKeyring(t)
	s := newStub(kr, queuesFor("mute-", 1, 3))
	client := startBufconn(t, s)
	m := emulator.NewMetrics()
	_, _ = runFleet(t, client, kr, emulator.Settings{CallTimeout: 5 * time.Second,
		Routers: 1, Prefix: "mute-", PollInterval: time.Hour, SilentRate: 1, Seed: 7,
	}, m)

	waitFor(t, 5*time.Second, "3 команды выданы и учтены молчанием", func() bool {
		_, _, _, delivered, _, _ := s.snapshot()
		return len(delivered) == 3 && counterSum(t, m.Registry(), "router_emulator_silent_total", "", "") == 3
	})
	_, verifyFail, reported, _, _, _ := s.snapshot()
	if reported != 0 {
		t.Fatalf("молчащий роутер вызвал ReportResult %d раз(а)", reported)
	}
	if verifyFail != 0 {
		t.Fatalf("подпись отклонена %d раз(а)", verifyFail)
	}
}

// TestRouter_SignsPollsWithFreshNonce: два опроса подряд — разные nonce, подпись проходит заглушку (R17).
func TestRouter_SignsPollsWithFreshNonce(t *testing.T) {
	kr := testKeyring(t)
	s := newStub(kr, map[string][]*routerv1.RouterCommand{})
	client := startBufconn(t, s)
	m := emulator.NewMetrics()
	_, _ = runFleet(t, client, kr, emulator.Settings{CallTimeout: 5 * time.Second,
		Routers: 1, Prefix: "idle-", PollInterval: time.Millisecond, Seed: 3,
	}, m)

	waitFor(t, 5*time.Second, "не меньше двух опросов", func() bool {
		polls, _, _, _, _, _ := s.snapshot()
		return polls >= 2
	})
	_, verifyFail, _, _, _, nonces := s.snapshot()
	if verifyFail != 0 {
		t.Fatalf("подпись опроса отклонена %d раз(а)", verifyFail)
	}
	for n, c := range nonces {
		if c != 1 {
			t.Fatalf("nonce %q использован %d раз(а)", n, c)
		}
	}
}

// TestRouter_ReportResultSignedWithOutcomeName: ReportResult подписан с command_id, именем outcome и message.
func TestRouter_ReportResultSignedWithOutcomeName(t *testing.T) {
	kr := testKeyring(t)
	s := newStub(kr, queuesFor("sig-", 1, 1))
	client := startBufconn(t, s)
	m := emulator.NewMetrics()
	_, _ = runFleet(t, client, kr, emulator.Settings{CallTimeout: 5 * time.Second,
		Routers: 1, Prefix: "sig-", PollInterval: time.Hour, Seed: 5,
	}, m)

	waitFor(t, 5*time.Second, "отчёт получен", func() bool {
		_, _, reported, _, _, _ := s.snapshot()
		return reported == 1
	})
	_, verifyFail, _, _, reports, _ := s.snapshot()
	if verifyFail != 0 {
		t.Fatalf("подпись ReportResult отклонена %d раз(а)", verifyFail)
	}
	r := reports[0]
	if r.commandID != "sig-1-cmd-0" {
		t.Errorf("command_id = %q", r.commandID)
	}
	if r.outcome != routerv1.CommandOutcome_COMMAND_OUTCOME_SUCCESS && r.outcome != routerv1.CommandOutcome_COMMAND_OUTCOME_FAILED {
		t.Errorf("outcome = %v, ожидалось SUCCESS или FAILED", r.outcome)
	}
	if r.message == "" {
		t.Errorf("message пустой")
	}
}

// TestRouter_ExecDelayIsRespected: между выдачей команды и отчётом — не меньше EMULATOR_EXEC_DELAY.
func TestRouter_ExecDelayIsRespected(t *testing.T) {
	const delay = 30 * time.Millisecond
	kr := testKeyring(t)
	s := newStub(kr, queuesFor("slow-", 1, 3))
	client := startBufconn(t, s)
	m := emulator.NewMetrics()
	_, _ = runFleet(t, client, kr, emulator.Settings{CallTimeout: 5 * time.Second,
		Routers: 1, Prefix: "slow-", PollInterval: time.Hour, ExecDelay: delay, Seed: 9,
	}, m)

	waitFor(t, 5*time.Second, "3 отчёта получены", func() bool {
		_, _, reported, _, _, _ := s.snapshot()
		return reported == 3
	})
	_, _, _, delivered, reports, _ := s.snapshot()
	at := map[string]time.Time{}
	for _, d := range delivered {
		at[d.commandID] = d.at
	}
	for _, r := range reports {
		if got := r.at.Sub(at[r.commandID]); got < delay {
			t.Errorf("команда %s: отчёт через %v, меньше задержки %v", r.commandID, got, delay)
		}
	}
}

// TestFleet_StopsOnContextCancel: отмена контекста завершает Run (все горутины роутеров).
func TestFleet_StopsOnContextCancel(t *testing.T) {
	kr := testKeyring(t)
	s := newStub(kr, map[string][]*routerv1.RouterCommand{})
	client := startBufconn(t, s)
	m := emulator.NewMetrics()
	cancel, done := runFleet(t, client, kr, emulator.Settings{CallTimeout: 5 * time.Second,
		Routers: 5, Prefix: "stop-", PollInterval: time.Millisecond, StartJitter: 10 * time.Millisecond, Seed: 11,
	}, m)

	waitFor(t, 5*time.Second, "опросы идут", func() bool {
		polls, _, _, _, _, _ := s.snapshot()
		return polls >= 5
	})
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run вернул ошибку после отмены: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("Run не завершился после отмены контекста")
	}
}

// TestNewFleet_RejectsBadSettings: некорректные параметры отвергаются при создании.
func TestNewFleet_RejectsBadSettings(t *testing.T) {
	kr := testKeyring(t)
	client := startBufconn(t, newStub(kr, nil))
	valid := emulator.Settings{CallTimeout: 5 * time.Second, Routers: 2, Prefix: "emu-router-", PollInterval: time.Second, FailureRate: 0.1, SilentRate: 0.05}

	cases := []struct {
		name   string
		mutate func(*emulator.Settings)
	}{
		{"нет роутеров", func(s *emulator.Settings) { s.Routers = 0 }},
		{"пустой префикс", func(s *emulator.Settings) { s.Prefix = "" }},
		{"интервал опроса 0", func(s *emulator.Settings) { s.PollInterval = 0 }},
		{"отрицательная задержка", func(s *emulator.Settings) { s.ExecDelay = -time.Second }},
		{"отрицательный сдвиг старта", func(s *emulator.Settings) { s.StartJitter = -time.Second }},
		{"доля отказов > 1", func(s *emulator.Settings) { s.FailureRate = 1.5 }},
		{"доля молчания < 0", func(s *emulator.Settings) { s.SilentRate = -0.1 }},
		{"отказы + молчание > 1", func(s *emulator.Settings) { s.FailureRate, s.SilentRate = 0.7, 0.6 }},
		{"срок вызова 0", func(s *emulator.Settings) { s.CallTimeout = 0 }},
		{"срок потока 0 в режиме watch", func(s *emulator.Settings) { s.Mode = emulator.ModeWatch; s.WatchTimeout = 0 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			set := valid
			tc.mutate(&set)
			if _, err := emulator.NewFleet(client, kr, set, emulator.NewMetrics(), nil); err == nil {
				t.Fatalf("NewFleet принял %s", tc.name)
			}
		})
	}
	if _, err := emulator.NewFleet(client, kr, valid, emulator.NewMetrics(), nil); err != nil {
		t.Fatalf("корректные параметры отвергнуты: %v", err)
	}
}

// TestSignMetadata_HeadersMatchContract: метаданные для grpcurl проходят Keyring.Verify и содержат все пять ключей.
func TestSignMetadata_HeadersMatchContract(t *testing.T) {
	kr := testKeyring(t)
	call := routerauth.Call{
		FullMethod: reportFullMethod,
		RouterID:   "emu-router-7",
		Body:       routerauth.Body{CommandID: "c-1", Outcome: "COMMAND_OUTCOME_FAILED", Message: "тест"},
	}
	now := time.Unix(1_800_000_000, 0)
	md, err := emulator.SignMetadata(kr, call, now)
	if err != nil {
		t.Fatalf("SignMetadata: %v", err)
	}
	for _, key := range []string{routerauth.HeaderRouterID, routerauth.HeaderTS, routerauth.HeaderNonce,
		routerauth.HeaderKeyID, routerauth.HeaderSig} {
		if len(md.Get(key)) != 1 {
			t.Fatalf("заголовок %s: нет или несколько значений", key)
		}
	}
	meta := routerauth.Meta{
		RouterID: md.Get(routerauth.HeaderRouterID)[0],
		TS:       md.Get(routerauth.HeaderTS)[0],
		Nonce:    md.Get(routerauth.HeaderNonce)[0],
		KeyID:    md.Get(routerauth.HeaderKeyID)[0],
		Sig:      md.Get(routerauth.HeaderSig)[0],
	}
	if err := kr.Verify(call, meta, now); err != nil {
		t.Fatalf("подпись из SignMetadata не проходит Verify: %v", err)
	}
}

// hangStub — сервер, который принимает вызовы и не отвечает, пока клиент не отменит их.
type hangStub struct {
	routerv1.UnimplementedRouterAgentServiceServer
	polls atomic.Int32
}

func (h *hangStub) PollCommand(ctx context.Context, _ *routerv1.PollCommandRequest) (*routerv1.PollCommandResponse, error) {
	h.polls.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestRouter_CallTimeoutReleasesHungPoll: сервер молчит — каждый вызов прерывается по EMULATOR_CALL_TIMEOUT, роутер опрашивает
// снова (Constitution IV: у каждого исходящего вызова есть тайм-аут). Без срока первый опрос висел бы до отмены флота.
func TestRouter_CallTimeoutReleasesHungPoll(t *testing.T) {
	kr := testKeyring(t)
	h := &hangStub{}
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	routerv1.RegisterRouterAgentServiceServer(srv, h)
	go func() { _ = srv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(); srv.Stop() })

	m := emulator.NewMetrics()
	cancel, _ := runFleet(t, routerv1.NewRouterAgentServiceClient(conn), kr, emulator.Settings{
		CallTimeout: 100 * time.Millisecond, Routers: 1, Prefix: "hang-", PollInterval: 20 * time.Millisecond, Seed: 1,
	}, m)
	defer cancel()

	waitFor(t, 5*time.Second, "не меньше трёх опросов прерваны по сроку", func() bool {
		return h.polls.Load() >= 3 && counterSum(t, m.Registry(), "router_emulator_polls_total", "result", "error") >= 3
	})
}

// hangReportStub — первый опрос выдаёт команду, ReportResult не отвечает, пока клиент не отменит вызов.
type hangReportStub struct {
	routerv1.UnimplementedRouterAgentServiceServer
	polls   atomic.Int32
	reports atomic.Int32
}

func (h *hangReportStub) PollCommand(context.Context, *routerv1.PollCommandRequest) (*routerv1.PollCommandResponse, error) {
	if h.polls.Add(1) == 1 {
		return &routerv1.PollCommandResponse{Command: &routerv1.RouterCommand{
			CommandId: "hang-cmd-1", Type: routerv1.CommandType_COMMAND_TYPE_REBOOT,
		}}, nil
	}
	return &routerv1.PollCommandResponse{}, nil
}

func (h *hangReportStub) ReportResult(ctx context.Context, _ *routerv1.ReportResultRequest) (*routerv1.ReportResultResponse, error) {
	h.reports.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestRouter_CallTimeoutReleasesHungReport: зависший ReportResult прерывается по EMULATOR_CALL_TIMEOUT, учитывается как ошибка
// ответа, и роутер продолжает опрашивать (T071: срок и у ответа, не только у опроса).
func TestRouter_CallTimeoutReleasesHungReport(t *testing.T) {
	kr := testKeyring(t)
	h := &hangReportStub{}
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	routerv1.RegisterRouterAgentServiceServer(srv, h)
	go func() { _ = srv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(); srv.Stop() })

	m := emulator.NewMetrics()
	cancel, _ := runFleet(t, routerv1.NewRouterAgentServiceClient(conn), kr, emulator.Settings{
		CallTimeout: 100 * time.Millisecond, Routers: 1, Prefix: "hangrep-", PollInterval: 20 * time.Millisecond, Seed: 1,
	}, m)
	defer cancel()

	waitFor(t, 5*time.Second, "ответ прерван по сроку и опросы продолжились", func() bool {
		return h.reports.Load() == 1 && h.polls.Load() >= 3 &&
			counterSum(t, m.Registry(), "router_emulator_reports_total", "outcome", "error") >= 1
	})
}
