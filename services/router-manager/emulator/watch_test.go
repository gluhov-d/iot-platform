package emulator_test

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/gluhov-d/iot-platform/services/router-manager/emulator"
	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

const watchFullMethod = "/iotplatform.router.v1.RouterAgentService/WatchCommands"

type watchStream = grpc.ServerStreamingServer[routerv1.WatchCommandsResponse]

// watchStub — заглушка с потоком WatchCommands: опрос и ответ — как у stub, поток — по сценарию script на каждое открытие.
type watchStub struct {
	*stub
	script func(open int, routerID string, srv watchStream) error

	wmu    sync.Mutex
	opens  int
	nonces map[string]int
}

func newWatchStub(kr routerauth.Keyring, queues map[string][]*routerv1.RouterCommand, script func(int, string, watchStream) error) *watchStub {
	return &watchStub{stub: newStub(kr, queues), script: script, nonces: map[string]int{}}
}

func (w *watchStub) WatchCommands(_ *routerv1.WatchCommandsRequest, srv watchStream) error {
	// Подпись открытия проверяется настоящим Keyring.Verify: метод — WatchCommands, тело пустое.
	routerID, err := w.verify(srv.Context(), watchFullMethod, routerauth.Body{})
	if err != nil {
		return err
	}
	w.wmu.Lock()
	w.opens++
	open := w.opens
	w.wmu.Unlock()
	return w.script(open, routerID, srv)
}

func (w *watchStub) openCount() int {
	w.wmu.Lock()
	defer w.wmu.Unlock()
	return w.opens
}

func startWatchBufconn(t *testing.T, s routerv1.RouterAgentServiceServer) routerv1.RouterAgentServiceClient {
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
	t.Cleanup(func() { _ = conn.Close(); srv.Stop() })
	return routerv1.NewRouterAgentServiceClient(conn)
}

func cmdCreatedAt(id string, created time.Time) *routerv1.RouterCommand {
	return &routerv1.RouterCommand{
		CommandId: id,
		Type:      routerv1.CommandType_COMMAND_TYPE_REBOOT,
		CreatedAt: timestamppb.New(created),
	}
}

func watchSettings(prefix string) emulator.Settings {
	return emulator.Settings{
		Mode: emulator.ModeWatch, CallTimeout: 2 * time.Second, WatchTimeout: 5 * time.Second, Routers: 1, Prefix: prefix,
		PollInterval: time.Hour, Seed: 1,
	}
}

func sendThenBlock(cmds ...*routerv1.RouterCommand) func(int, string, watchStream) error {
	return func(_ int, _ string, srv watchStream) error {
		for _, c := range cmds {
			if err := srv.Send(&routerv1.WatchCommandsResponse{Command: c}); err != nil {
				return err
			}
		}
		<-srv.Context().Done()
		return nil
	}
}

func TestFleetWatch_ReceivesCommandWithoutPollingAndRecordsDeliveryDelay(t *testing.T) {
	kr := testKeyring(t)
	created := time.Now().Add(-300 * time.Millisecond)
	s := newWatchStub(kr, nil, sendThenBlock(cmdCreatedAt("w-1-cmd", created)))
	m := emulator.NewMetrics()
	_, _ = runFleet(t, startWatchBufconn(t, s), kr, watchSettings("w-"), m)

	waitFor(t, 5*time.Second, "команда получена из потока и на неё отправлен ответ", func() bool {
		_, _, reported, _, _, _ := s.snapshot()
		return reported == 1
	})

	polls, verifyFail, _, _, reports, _ := s.snapshot()
	if polls != 0 {
		t.Errorf("опросов = %d, want 0: в режиме watch роутер не опрашивает", polls)
	}
	if verifyFail != 0 {
		t.Errorf("подпись отклонена %d раз: открытие потока подписывается методом WatchCommands", verifyFail)
	}
	if reports[0].commandID != "w-1-cmd" || reports[0].outcome != routerv1.CommandOutcome_COMMAND_OUTCOME_SUCCESS {
		t.Errorf("ответ = %+v, want SUCCESS на w-1-cmd", reports[0])
	}
	d := m.Deliveries()
	if d.Count() != 1 {
		t.Fatalf("записей задержки выдачи = %d, want 1", d.Count())
	}
	if p := d.Percentile(0.5); p < 300*time.Millisecond || p > 3*time.Second {
		t.Errorf("задержка выдачи = %v, want от 300 мс (создана 300 мс назад) до 3 с", p)
	}
}

// Исполнение команды не задерживает приём следующей: задержка выдачи — время до получения, а не до конца обработки предыдущей.
func TestFleetWatch_ExecutionDoesNotDelayReceivingNextCommand(t *testing.T) {
	kr := testKeyring(t)
	now := time.Now()
	s := newWatchStub(kr, nil, sendThenBlock(cmdCreatedAt("w-1-a", now), cmdCreatedAt("w-1-b", now)))
	m := emulator.NewMetrics()
	set := watchSettings("w-")
	set.ExecDelay = 500 * time.Millisecond
	_, _ = runFleet(t, startWatchBufconn(t, s), kr, set, m)

	waitFor(t, 5*time.Second, "обе команды получены", func() bool { return m.Deliveries().Count() == 2 })

	if max := m.Deliveries().Percentile(1); max > 300*time.Millisecond {
		t.Errorf("наибольшая задержка выдачи %v при исполнении 500 мс: приём ждал ответа на первую команду", max)
	}
	waitFor(t, 5*time.Second, "оба ответа отправлены", func() bool {
		_, _, reported, _, _, _ := s.snapshot()
		return reported == 2
	})
}

func TestFleetWatch_ReconnectsAfterOKEndWithFreshSignature(t *testing.T) {
	kr := testKeyring(t)
	script := func(open int, _ string, srv watchStream) error {
		if open == 1 {
			return nil // срок жизни потока вышел: статус OK
		}
		return sendThenBlock(cmdCreatedAt("w-1-after", time.Now()))(open, "", srv)
	}
	s := newWatchStub(kr, nil, script)
	m := emulator.NewMetrics()
	_, _ = runFleet(t, startWatchBufconn(t, s), kr, watchSettings("w-"), m) // PollInterval — час

	waitFor(t, 5*time.Second, "команда получена после переподключения", func() bool {
		_, _, reported, _, _, _ := s.snapshot()
		return reported == 1
	})

	if n := s.openCount(); n < 2 {
		t.Fatalf("открытий потока = %d, want не меньше 2", n)
	}
	_, verifyFail, _, _, _, nonces := s.snapshot()
	calls := 0
	for _, c := range nonces {
		calls += c
	}
	if verifyFail != 0 || len(nonces) != calls {
		t.Errorf("verifyFail = %d, уникальных nonce %d из %d вызовов: каждое подключение подписывается заново", verifyFail, len(nonces), calls)
	}
	if got := counterSum(t, m.Registry(), "router_emulator_watch_streams_total", "result", "ended"); got < 1 {
		t.Errorf("watch_streams_total{result=ended} = %v, want не меньше 1", got)
	}
}

// Сервер открыл поток и молчит (соединение потеряно без закрытия): поток прерывается по сроку EMULATOR_WATCH_STREAM_TIMEOUT,
// роутер опрашивает и снова пробует поток (Constitution IV: у каждого исходящего вызова есть тайм-аут).
func TestFleetWatch_SilentStreamIsAbortedByStreamTimeout(t *testing.T) {
	kr := testKeyring(t)
	script := func(_ int, _ string, srv watchStream) error {
		<-srv.Context().Done() // ничего не шлёт и не закрывает поток
		return nil
	}
	s := newWatchStub(kr, queuesFor("w-", 1, 1), script)
	m := emulator.NewMetrics()
	set := watchSettings("w-")
	set.WatchTimeout = 300 * time.Millisecond
	_, _ = runFleet(t, startWatchBufconn(t, s), kr, set, m) // PollInterval — час: опрос возможен только после обрыва потока

	waitFor(t, 5*time.Second, "молчащий поток прерван по сроку, роутер опросил и получил команду", func() bool {
		polls, _, reported, _, _, _ := s.snapshot()
		return polls >= 1 && reported == 1
	})
	if got := counterSum(t, m.Registry(), "router_emulator_watch_streams_total", "result", "error"); got < 1 {
		t.Errorf("watch_streams_total{result=error} = %v, want не меньше 1: обрыв по сроку считается ошибкой потока", got)
	}
}

// Поток отклонён (предел потоков, метод не поддержан): роутер возвращается к опросу, затем снова пробует поток.
func TestFleetWatch_FallsBackToPollingWhenStreamIsRejectedThenRetries(t *testing.T) {
	kr := testKeyring(t)
	script := func(open int, _ string, srv watchStream) error {
		if open == 1 {
			return status.Error(codes.ResourceExhausted, "too many streams")
		}
		<-srv.Context().Done()
		return nil
	}
	s := newWatchStub(kr, queuesFor("w-", 1, 1), script)
	m := emulator.NewMetrics()
	set := watchSettings("w-")
	set.PollInterval = 50 * time.Millisecond
	_, _ = runFleet(t, startWatchBufconn(t, s), kr, set, m)

	waitFor(t, 5*time.Second, "команда выдана опросом, поток открыт повторно", func() bool {
		polls, _, reported, _, _, _ := s.snapshot()
		return polls >= 1 && reported == 1 && s.openCount() >= 2
	})
	if got := counterSum(t, m.Registry(), "router_emulator_watch_streams_total", "result", "error"); got < 1 {
		t.Errorf("watch_streams_total{result=error} = %v, want не меньше 1", got)
	}
}

func TestFleetWatch_StopsOnCancelWhileStreamIsOpen(t *testing.T) {
	kr := testKeyring(t)
	var open atomic.Int64
	script := func(_ int, _ string, srv watchStream) error {
		open.Add(1)
		<-srv.Context().Done()
		return nil
	}
	s := newWatchStub(kr, nil, script)
	cancel, done := runFleet(t, startWatchBufconn(t, s), kr, watchSettings("w-"), emulator.NewMetrics())
	waitFor(t, 5*time.Second, "поток открыт", func() bool { return open.Load() == 1 })

	cancel()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("флот не остановился за 3 с после отмены")
	}
}

// Опрос тоже записывает задержку выдачи по created_at: режимы сравниваются по одной метрике.
func TestFleetPoll_RecordsDeliveryDelayFromCreatedAt(t *testing.T) {
	kr := testKeyring(t)
	q := map[string][]*routerv1.RouterCommand{"p-1": {cmdCreatedAt("p-1-cmd", time.Now().Add(-200*time.Millisecond))}}
	s := newStub(kr, q)
	m := emulator.NewMetrics()
	set := emulator.Settings{CallTimeout: 2 * time.Second, Routers: 1, Prefix: "p-", PollInterval: time.Hour, Seed: 1}
	_, _ = runFleet(t, startBufconn(t, s), kr, set, m) // Mode пуст — опрос

	waitFor(t, 5*time.Second, "команда получена опросом", func() bool { return m.Deliveries().Count() == 1 })
	if p := m.Deliveries().Percentile(0.5); p < 200*time.Millisecond || p > 3*time.Second {
		t.Errorf("задержка выдачи = %v, want от 200 мс до 3 с", p)
	}
}

func TestFleet_ModeValidation(t *testing.T) {
	kr := testKeyring(t)
	client := startBufconn(t, newStub(kr, nil))
	base := emulator.Settings{CallTimeout: time.Second, WatchTimeout: time.Second, Routers: 1, Prefix: "m-", PollInterval: time.Second}
	for mode, ok := range map[string]bool{"": true, "poll": true, "watch": true, "stream": false, "WATCH": false} {
		set := base
		set.Mode = mode
		_, err := emulator.NewFleet(client, kr, set, nil, nil)
		if ok && err != nil {
			t.Errorf("режим %q отклонён: %v", mode, err)
		}
		if !ok && err == nil {
			t.Errorf("режим %q принят", mode)
		}
	}
}
