package grpc

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/adapter/in/grpc/auth"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/service"
	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

const watchMethod = "/iotplatform.router.v1.RouterAgentService/WatchCommands"

// --- заглушки и помощники потоковой выдачи ---

type fakeWatcher struct {
	watch func(ctx context.Context, routerID string, send func(model.Command) error) error
}

func (f *fakeWatcher) Watch(ctx context.Context, routerID string, send func(model.Command) error) error {
	return f.watch(ctx, routerID, send)
}

type fakeGauge struct{ opened, closed atomic.Int64 }

func (g *fakeGauge) WatchStreamOpened() { g.opened.Add(1) }
func (g *fakeGauge) WatchStreamClosed() { g.closed.Add(1) }

// routerStreamInterceptor — настоящий потоковый перехватчик подписи роутера над тестовыми ключами.
func routerStreamInterceptor(t *testing.T, kr routerauth.Keyring) grpc.StreamServerInterceptor {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	guard := auth.NewReplayGuard(auth.ReplayConfig{TTL: 120 * time.Second},
		&memReplay{seen: map[string]bool{}}, &memReplay{seen: map[string]bool{}}, nil, realClock{}, nopReplayMetrics{}, logger)
	return auth.NewRouterStreamInterceptor(kr, guard, realClock{}, logger, defaultReqTime)
}

// streamSigner подписывает открытие потока роутера: тело пустое, метод — полное имя WatchCommands.
func streamSigner(kr routerauth.Keyring, rid string) grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		meta, err := kr.Sign(routerauth.Call{FullMethod: method, RouterID: rid}, time.Now())
		if err != nil {
			return nil, err
		}
		return streamer(withMeta(ctx, meta), desc, cc, method, opts...)
	}
}

func signedStreams(t *testing.T) []grpc.DialOption {
	t.Helper()
	return []grpc.DialOption{grpc.WithStreamInterceptor(streamSigner(testKeyring(t), routerID))}
}

func blockUntilDone(ctx context.Context, _ string, _ func(model.Command) error) error {
	<-ctx.Done()
	return nil
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("не дождались: %s", what)
}

func openWatch(t *testing.T, h *harness) (routerv1.RouterAgentService_WatchCommandsClient, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	st, err := routerv1.NewRouterAgentServiceClient(h.conn).WatchCommands(ctx, &routerv1.WatchCommandsRequest{})
	if err != nil {
		t.Fatalf("WatchCommands: %v", err)
	}
	return st, cancel
}

// --- тесты ---

func TestWatchCommandsDeliversCommandAndUsesSignedRouterID(t *testing.T) {
	gotRouter := make(chan string, 1)
	h := start(t, startOpts{
		agent: &fakeAgent{},
		watch: &fakeWatcher{watch: func(ctx context.Context, rid string, send func(model.Command) error) error {
			gotRouter <- rid
			if err := send(model.Command{ID: cmdID, RouterID: rid, Type: model.TypeReboot, Status: model.StatusSent}); err != nil {
				return err
			}
			<-ctx.Done()
			return nil
		}},
		dial: signedStreams(t),
	})

	st, _ := openWatch(t, h)
	resp, err := st.Recv()
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	if resp.GetCommand().GetCommandId() != cmdID {
		t.Fatalf("command_id = %q, want %q", resp.GetCommand().GetCommandId(), cmdID)
	}
	if resp.GetCommand().GetType() != routerv1.CommandType_COMMAND_TYPE_REBOOT {
		t.Fatalf("type = %v, want REBOOT", resp.GetCommand().GetType())
	}
	if rid := <-gotRouter; rid != routerID {
		t.Fatalf("router_id в домене = %q, want %q из подписи", rid, routerID)
	}
}

func TestWatchCommandsRejectsMissingOrReusedSignature(t *testing.T) {
	var called atomic.Int64
	h := start(t, startOpts{
		agent: &fakeAgent{},
		watch: &fakeWatcher{watch: func(ctx context.Context, rid string, send func(model.Command) error) error {
			called.Add(1)
			return blockUntilDone(ctx, rid, send)
		}},
	})
	agent := routerv1.NewRouterAgentServiceClient(h.conn)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	st, err := agent.WatchCommands(ctx, &routerv1.WatchCommandsRequest{})
	if err == nil {
		_, err = st.Recv()
	}
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("без подписи: код = %v, want Unauthenticated", status.Code(err))
	}

	// Подпись одного открытия, повтор того же открытия — отказ (одноразовость, как у унарных).
	kr := testKeyring(t)
	meta, err := kr.Sign(routerauth.Call{FullMethod: watchMethod, RouterID: routerID}, time.Now())
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	sctx, scancel := context.WithCancel(withMeta(ctx, meta))
	first, err := agent.WatchCommands(sctx, &routerv1.WatchCommandsRequest{})
	if err != nil {
		t.Fatalf("первое открытие с подписью: %v", err)
	}
	eventually(t, "обработчик запущен", func() bool { return called.Load() == 1 })

	again, err := agent.WatchCommands(sctx, &routerv1.WatchCommandsRequest{})
	if err == nil {
		_, err = again.Recv()
	}
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("повтор подписи: код = %v, want Unauthenticated", status.Code(err))
	}
	scancel()
	_, _ = first.Recv()
	if n := called.Load(); n != 1 {
		t.Fatalf("обработчик вызван %d раз, want 1: отказанные открытия не доходят до домена", n)
	}
}

func TestWatchCommandsRejectsSignatureOfOtherMethod(t *testing.T) {
	h := start(t, startOpts{agent: &fakeAgent{}, watch: &fakeWatcher{watch: blockUntilDone}})
	kr := testKeyring(t)
	// Подпись опроса не годится для потока: метод входит в подписываемую строку.
	meta, err := kr.Sign(routerauth.Call{FullMethod: "/iotplatform.router.v1.RouterAgentService/PollCommand", RouterID: routerID}, time.Now())
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	ctx, cancel := context.WithTimeout(withMeta(context.Background(), meta), 3*time.Second)
	defer cancel()

	st, err := routerv1.NewRouterAgentServiceClient(h.conn).WatchCommands(ctx, &routerv1.WatchCommandsRequest{})
	if err == nil {
		_, err = st.Recv()
	}
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("подпись другого метода: код = %v, want Unauthenticated", status.Code(err))
	}
}

func TestWatchCommandsCountsAuthFailureAndObservesCode(t *testing.T) {
	h := start(t, startOpts{agent: &fakeAgent{}, watch: &fakeWatcher{watch: blockUntilDone}})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	st, err := routerv1.NewRouterAgentServiceClient(h.conn).WatchCommands(ctx, &routerv1.WatchCommandsRequest{})
	if err == nil {
		_, _ = st.Recv()
	}

	eventually(t, "код потока в телеметрии", func() bool {
		calls, failures := h.tel.snapshot()
		return calls[watchMethod] == "Unauthenticated" && len(failures) == 1 && failures[0] == reasonUnauthenticated
	})
}

func TestWatchCommandsLimitsStreamsPerInstance(t *testing.T) {
	started := make(chan struct{}, 4)
	gauge := &fakeGauge{}
	h := start(t, startOpts{
		agent: &fakeAgent{},
		watch: &fakeWatcher{watch: func(ctx context.Context, rid string, send func(model.Command) error) error {
			started <- struct{}{}
			return blockUntilDone(ctx, rid, send)
		}},
		watchGauge: gauge,
		maxStreams: 1,
		dial:       signedStreams(t),
	})

	first, cancelFirst := openWatch(t, h)
	<-started

	second, _ := openWatch(t, h)
	if _, err := second.Recv(); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("поток сверх предела: код = %v, want ResourceExhausted", status.Code(err))
	}
	if n := gauge.opened.Load(); n != 1 {
		t.Fatalf("открытых потоков в метрике = %d, want 1: отказанный не считается", n)
	}

	// Освободившееся место занимает следующий поток.
	cancelFirst()
	_, _ = first.Recv()
	eventually(t, "поток закрыт в метрике", func() bool { return gauge.closed.Load() == 1 })
	third, _ := openWatch(t, h)
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("после освобождения места новый поток не открылся")
	}
	_ = third
}

func TestWatchCommandsEndsWithOKAtMaxDuration(t *testing.T) {
	h := start(t, startOpts{
		agent:       &fakeAgent{},
		watch:       &fakeWatcher{watch: blockUntilDone},
		maxDuration: 150 * time.Millisecond,
		dial:        signedStreams(t),
	})

	st, _ := openWatch(t, h)
	begin := time.Now()
	_, err := st.Recv()

	// OK у потока — io.EOF на стороне клиента: роутер подключается заново с новой подписью.
	if !errors.Is(err, io.EOF) {
		t.Fatalf("по сроку жизни: Recv = %v, want io.EOF (статус OK)", err)
	}
	if d := time.Since(begin); d < 100*time.Millisecond || d > 2*time.Second {
		t.Fatalf("поток закрылся через %v, want около 150 мс", d)
	}
}

func TestWatchCommandsMapsDomainErrors(t *testing.T) {
	cases := map[string]struct {
		err  error
		want codes.Code
	}{
		"хранилище":     {model.ErrStorageUnavailable, codes.Unavailable},
		"не настроено":  {service.ErrWatchDisabled, codes.Unimplemented},
		"неизвестная":   {errors.New("текст с данными"), codes.Internal},
		"срок контекст": {context.DeadlineExceeded, codes.DeadlineExceeded},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			h := start(t, startOpts{
				agent: &fakeAgent{},
				watch: &fakeWatcher{watch: func(context.Context, string, func(model.Command) error) error { return tc.err }},
				dial:  signedStreams(t),
			})
			st, _ := openWatch(t, h)
			_, err := st.Recv()
			if status.Code(err) != tc.want {
				t.Fatalf("код = %v, want %v", status.Code(err), tc.want)
			}
			if tc.want == codes.Internal && status.Convert(err).Message() != "internal error" {
				t.Fatalf("текст клиенту = %q, want без внутренностей", status.Convert(err).Message())
			}
		})
	}
}

func TestWatchCommandsWithoutWatcherIsUnimplemented(t *testing.T) {
	h := start(t, startOpts{agent: &fakeAgent{}, dial: signedStreams(t)})
	st, _ := openWatch(t, h)
	if _, err := st.Recv(); status.Code(err) != codes.Unimplemented {
		t.Fatalf("без Watcher: код = %v, want Unimplemented", status.Code(err))
	}
}

func TestWatchCommandsPanicInWatcherDoesNotStopServer(t *testing.T) {
	var calls atomic.Int64
	h := start(t, startOpts{
		agent: &fakeAgent{},
		watch: &fakeWatcher{watch: func(ctx context.Context, rid string, send func(model.Command) error) error {
			if calls.Add(1) == 1 {
				panic("сбой")
			}
			return blockUntilDone(ctx, rid, send)
		}},
		dial: signedStreams(t),
	})

	st, _ := openWatch(t, h)
	if _, err := st.Recv(); status.Code(err) != codes.Internal {
		t.Fatalf("паника: код = %v, want Internal", status.Code(err))
	}
	// Сервер жив: следующий поток открывается.
	next, cancel := openWatch(t, h)
	defer cancel()
	eventually(t, "второй поток дошёл до обработчика", func() bool { return calls.Load() == 2 })
	_ = next
}

// hangingStore — хранилище одноразовости, которое не отвечает, пока не истечёт срок вызова.
type hangingStore struct{}

func (hangingStore) Remember(ctx context.Context, _, _ string, _ time.Duration) (bool, error) {
	<-ctx.Done()
	return false, ctx.Err()
}
func (hangingStore) Activate(ctx context.Context, _ time.Duration) error {
	<-ctx.Done()
	return ctx.Err()
}
func (hangingStore) Active(ctx context.Context) (bool, time.Duration, error) {
	<-ctx.Done()
	return false, 0, ctx.Err()
}

func TestWatchCommandsSignatureCheckIsBoundedByRequestTimeout(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	guard := auth.NewReplayGuard(auth.ReplayConfig{TTL: 120 * time.Second},
		hangingStore{}, hangingStore{}, hangingStore{}, realClock{}, nopReplayMetrics{}, logger)
	var called atomic.Int64
	h := start(t, startOpts{
		agent: &fakeAgent{},
		watch: &fakeWatcher{watch: func(ctx context.Context, rid string, send func(model.Command) error) error {
			called.Add(1)
			return blockUntilDone(ctx, rid, send)
		}},
		streamAuth: auth.NewRouterStreamInterceptor(testKeyring(t), guard, realClock{}, logger, 200*time.Millisecond),
		dial:       signedStreams(t),
	})

	begin := time.Now()
	st, _ := openWatch(t, h)
	_, err := st.Recv()

	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("зависшее хранилище одноразовости: код = %v, want DeadlineExceeded", status.Code(err))
	}
	if d := time.Since(begin); d > 2*time.Second {
		t.Fatalf("открытие потока ждало %v, want около 200 мс", d)
	}
	if called.Load() != 0 {
		t.Fatal("поток без проверенной подписи дошёл до домена")
	}
}

// Остановка сервера не ждёт срока жизни потока: потоки завершаются статусом OK, роутеры переподключаются к другому
// экземпляру, а GracefulStop не упирается в ROUTER_SHUTDOWN_TIMEOUT.
func TestWatchCommandsEndWithOKWhenServerShutsDown(t *testing.T) {
	h := start(t, startOpts{
		agent: &fakeAgent{},
		watch: &fakeWatcher{watch: blockUntilDone},
		dial:  signedStreams(t),
	})
	st, _ := openWatch(t, h)
	recv := make(chan error, 1)
	go func() { _, err := st.Recv(); recv <- err }()
	time.Sleep(50 * time.Millisecond) // поток дошёл до обработчика

	begin := time.Now()
	h.srv.Shutdown(5 * time.Second)

	select {
	case err := <-recv:
		if !errors.Is(err, io.EOF) {
			t.Fatalf("при остановке сервера: Recv = %v, want io.EOF (статус OK)", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("поток не завершился при остановке сервера")
	}
	if d := time.Since(begin); d > 3*time.Second {
		t.Fatalf("остановка заняла %v: сервер ждал срока жизни потока", d)
	}
}

// blackholeConn — соединение клиента, которое «умирает» без закрытия (питание, сеть): после kill ничего не читает и не
// отвечает, запись молча теряется; ни FIN, ни RST серверу не приходит.
type blackholeConn struct {
	net.Conn
	dead   atomic.Bool
	closed chan struct{}
	once   sync.Once
}

func newBlackholeConn(c net.Conn) *blackholeConn {
	return &blackholeConn{Conn: c, closed: make(chan struct{})}
}

func (b *blackholeConn) Read(p []byte) (int, error) {
	if b.dead.Load() {
		<-b.closed
		return 0, net.ErrClosed
	}
	return b.Conn.Read(p)
}

func (b *blackholeConn) Write(p []byte) (int, error) {
	if b.dead.Load() {
		return len(p), nil
	}
	return b.Conn.Write(p)
}

func (b *blackholeConn) Close() error {
	b.once.Do(func() { close(b.closed) })
	return b.Conn.Close()
}

// Клиент жив, но не читает поток: отправка блокируется потоком управления. Сервер не ждёт вечно — закрывает поток по сроку
// отправки и освобождает место (иначе до ROUTER_WATCH_MAX_DURATION он держит место и забирает команды роутера).
func TestWatchCommandsClosesStreamWhenClientDoesNotRead(t *testing.T) {
	gauge := &fakeGauge{}
	ended := make(chan error, 1)
	h := start(t, startOpts{
		agent:       &fakeAgent{},
		watchGauge:  gauge,
		sendTimeout: 300 * time.Millisecond,
		watch: &fakeWatcher{watch: func(ctx context.Context, rid string, send func(model.Command) error) error {
			for {
				if err := send(model.Command{ID: cmdID, RouterID: rid, Type: model.TypeReboot, Status: model.StatusSent}); err != nil {
					ended <- err
					return err
				}
			}
		}},
		dial: signedStreams(t),
	})
	_, _ = openWatch(t, h) // Recv не вызывается: окно потока управления заполняется

	select {
	case <-ended:
	case <-time.After(10 * time.Second):
		t.Fatal("отправка в поток не прервана по сроку ROUTER_WATCH_SEND_TIMEOUT за 10 с: клиент не читает")
	}
	eventually(t, "место под поток освобождено", func() bool { return gauge.closed.Load() == 1 })
}

// Клиент умер без закрытия соединения: сервер обнаруживает это проверкой живости (keepalive) и закрывает поток, не ожидая
// срока жизни потока и таймаута TCP.
func TestWatchCommandsClosesStreamWhenClientDiesWithoutClosingConnection(t *testing.T) {
	gauge := &fakeGauge{}
	var conn *blackholeConn
	delivered := make(chan struct{})
	h := start(t, startOpts{
		agent:            &fakeAgent{},
		watchGauge:       gauge,
		keepaliveTime:    time.Second,
		keepaliveTimeout: time.Second,
		wrapConn: func(c net.Conn) net.Conn {
			conn = newBlackholeConn(c)
			return conn
		},
		watch: &fakeWatcher{watch: func(ctx context.Context, rid string, send func(model.Command) error) error {
			if err := send(model.Command{ID: cmdID, RouterID: rid, Type: model.TypeReboot, Status: model.StatusSent}); err != nil {
				return err
			}
			close(delivered)
			<-ctx.Done()
			return nil
		}},
		dial: signedStreams(t),
	})
	st, cancelWatch := openWatch(t, h)
	recvErr := make(chan error, 1)
	go func() { _, err := st.Recv(); recvErr <- err }()
	select {
	case err := <-recvErr:
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
	case <-time.After(5 * time.Second):
		cancelWatch()
		t.Fatal("первая команда в поток не пришла за 5 с")
	}
	select {
	case <-delivered:
	case <-time.After(5 * time.Second):
		t.Fatal("обработчик не завершил отправку за 5 с")
	}
	conn.dead.Store(true) // клиент пропал: сервер ничего не получает и не получает ответа на проверку живости

	eventually10(t, "поток закрыт сервером после потери клиента", func() bool { return gauge.closed.Load() == 1 })
}

func eventually10(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("не дождались: %s", what)
}
