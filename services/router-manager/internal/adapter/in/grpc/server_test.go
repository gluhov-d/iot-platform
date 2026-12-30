package grpc

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/adapter/in/grpc/auth"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/service"
	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

const (
	routerID       = "router-1"
	cmdID          = "0190a7c4-7d3e-7b2a-9c1f-2e4d6a8b0c12"
	adminAuthz     = "Bearer admin"
	readerAuthz    = "Bearer reader"
	domainName     = "router-manager.iotplatform"
	defaultReqTime = 2 * time.Second
	masterKeyID    = "k1"
)

// --- заглушки сервиса (интерфейсы Admin и Agent) ---

type fakeAdmin struct {
	create func(ctx context.Context, in model.NewCommand) (model.Command, bool, error)
	get    func(ctx context.Context, id string) (model.Command, error)
	find   func(ctx context.Context, routerID, requestID string) (model.Command, error)
	cancel func(ctx context.Context, id string) (model.Command, error)
}

func (f *fakeAdmin) Create(ctx context.Context, in model.NewCommand) (model.Command, bool, error) {
	return f.create(ctx, in)
}

func (f *fakeAdmin) Get(ctx context.Context, id string) (model.Command, error) {
	return f.get(ctx, id)
}

func (f *fakeAdmin) FindByRequestID(ctx context.Context, routerID, requestID string) (model.Command, error) {
	return f.find(ctx, routerID, requestID)
}

func (f *fakeAdmin) Cancel(ctx context.Context, id string) (model.Command, error) {
	return f.cancel(ctx, id)
}

type fakeAgent struct {
	poll   func(ctx context.Context, routerID string) (service.PollResult, error)
	report func(ctx context.Context, routerID, commandID string, out model.Outcome, msg string) (model.Command, bool, error)
}

func (f *fakeAgent) Poll(ctx context.Context, routerID string) (service.PollResult, error) {
	return f.poll(ctx, routerID)
}

func (f *fakeAgent) Report(ctx context.Context, routerID, commandID string, out model.Outcome, msg string) (model.Command, bool, error) {
	return f.report(ctx, routerID, commandID, out, msg)
}

// fakeTelemetry запоминает вызовы наблюдаемости.
type fakeTelemetry struct {
	mu       sync.Mutex
	calls    map[string]string // полное имя метода → код
	failures []string
}

func (f *fakeTelemetry) ObserveCall(fullMethod, code string, _ time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.calls == nil {
		f.calls = map[string]string{}
	}
	f.calls[fullMethod] = code
}

func (f *fakeTelemetry) AuthFailure(reason string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failures = append(f.failures, reason)
}

func (f *fakeTelemetry) snapshot() (map[string]string, []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	calls := map[string]string{}
	for k, v := range f.calls {
		calls[k] = v
	}
	return calls, append([]string(nil), f.failures...)
}

// adminStub — заглушка проверки сервисного токена (JWKS не поднимаем): нет токена → UNAUTHENTICATED,
// токен читателя → PERMISSION_DENIED на любом методе администратора; остальные вызовы проходят.
func adminStub() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if !strings.HasPrefix(info.FullMethod, auth.RouterAdminPrefix) {
			return handler(ctx, req)
		}
		md, _ := metadata.FromIncomingContext(ctx)
		vals := md.Get("authorization")
		switch {
		case len(vals) == 0:
			return nil, status.Error(codes.Unauthenticated, "unauthenticated")
		case vals[0] == readerAuthz:
			return nil, status.Error(codes.PermissionDenied, "permission denied")
		}
		// Как настоящий перехватчик: проверенный client_id доходит до обработчика (правка 1).
		return handler(auth.WithClientID(ctx, "router-manager-consumer"), req)
	}
}

// --- подпись роутера: настоящий перехватчик auth с тестовыми ключами routerauth ---

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

type memReplay struct {
	mu   sync.Mutex
	seen map[string]bool
}

func (m *memReplay) Remember(_ context.Context, routerID, sig string, _ time.Duration) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := routerID + "|" + sig
	if m.seen[key] {
		return false, nil
	}
	m.seen[key] = true
	return true, nil
}

type nopReplayMetrics struct{}

func (nopReplayMetrics) ReplayCheck(string, string) {}

func testKeyring(t *testing.T) routerauth.Keyring {
	t.Helper()
	kr, err := routerauth.NewKeyring(map[string][]byte{masterKeyID: []byte("тестовый-мастер-ключ")}, masterKeyID, time.Minute)
	if err != nil {
		t.Fatalf("NewKeyring: %v", err)
	}
	return kr
}

// routerInterceptor — настоящий перехватчик подписи роутера над тестовыми ключами.
func routerInterceptor(t *testing.T, kr routerauth.Keyring) grpc.UnaryServerInterceptor {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	guard := auth.NewReplayGuard(auth.ReplayConfig{TTL: 120 * time.Second},
		&memReplay{seen: map[string]bool{}}, &memReplay{seen: map[string]bool{}}, nil, realClock{}, nopReplayMetrics{}, logger)
	return auth.NewRouterInterceptor(kr, guard, realClock{}, logger)
}

// signer подписывает каждый исходящий вызов роутера (поля тела — как у сервиса, data-model.md).
func signer(kr routerauth.Keyring, rid string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		meta, err := kr.Sign(routerauth.Call{FullMethod: method, RouterID: rid, Body: bodyOf(req)}, time.Now())
		if err != nil {
			return err
		}
		return invoker(withMeta(ctx, meta), method, req, reply, cc, opts...)
	}
}

func bodyOf(req any) routerauth.Body {
	if r, ok := req.(*routerv1.ReportResultRequest); ok {
		return routerauth.Body{CommandID: r.GetCommandId(), Outcome: r.GetOutcome().String(), Message: r.GetMessage()}
	}
	return routerauth.Body{}
}

func withMeta(ctx context.Context, m routerauth.Meta) context.Context {
	return metadata.AppendToOutgoingContext(ctx,
		routerauth.HeaderRouterID, m.RouterID,
		routerauth.HeaderTS, m.TS,
		routerauth.HeaderNonce, m.Nonce,
		routerauth.HeaderKeyID, m.KeyID,
		routerauth.HeaderSig, m.Sig,
	)
}

// --- запуск сервера и клиента в памяти ---

type harness struct {
	srv  *Server
	conn *grpc.ClientConn
	tel  *fakeTelemetry
}

type startOpts struct {
	admin      *fakeAdmin
	agent      *fakeAgent
	reqTimeout time.Duration
	reflection bool
	dial       []grpc.DialOption
	// Потоковая выдача (watch_test.go): nil — WatchCommands не подключён.
	watch       Watcher
	watchGauge  WatchTelemetry
	maxStreams  int
	maxDuration time.Duration
	sendTimeout time.Duration
	// Проверка живости клиента (keepalive сервера); wrapConn подменяет соединение клиента (мёртвый клиент без FIN).
	keepaliveTime, keepaliveTimeout time.Duration
	wrapConn                        func(net.Conn) net.Conn
	streamAuth                      grpc.StreamServerInterceptor // nil — настоящий перехватчик над тестовыми ключами
}

func start(t *testing.T, so startOpts) *harness {
	t.Helper()
	kr := testKeyring(t)
	tel := &fakeTelemetry{}
	if so.reqTimeout == 0 {
		so.reqTimeout = defaultReqTime
	}
	if so.maxStreams == 0 {
		so.maxStreams = 100
	}
	if so.maxDuration == 0 {
		so.maxDuration = time.Minute
	}
	streamAuth := so.streamAuth
	if streamAuth == nil {
		streamAuth = routerStreamInterceptor(t, kr)
	}
	srv := NewServer(Options{
		Admin:                so.admin,
		Agent:                so.agent,
		Watch:                so.watch,
		WatchTelemetry:       so.watchGauge,
		WatchMaxStreams:      so.maxStreams,
		WatchMaxDuration:     so.maxDuration,
		WatchSendTimeout:     so.sendTimeout,
		KeepaliveTime:        so.keepaliveTime,
		KeepaliveTimeout:     so.keepaliveTimeout,
		Auth:                 []grpc.UnaryServerInterceptor{adminStub(), routerInterceptor(t, kr)},
		AuthStream:           []grpc.StreamServerInterceptor{streamAuth},
		Telemetry:            tel,
		RequestTimeout:       so.reqTimeout,
		MaxConcurrentStreams: 100,
		Reflection:           so.reflection,
		Logger:               slog.New(slog.DiscardHandler),
	})

	lis := bufconn.Listen(1 << 20)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() { srv.Shutdown(5 * time.Second) })

	dial := append([]grpc.DialOption{
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			c, err := lis.DialContext(ctx)
			if err == nil && so.wrapConn != nil {
				c = so.wrapConn(c)
			}
			return c, err
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, so.dial...)
	conn, err := grpc.NewClient("passthrough:///bufnet", dial...)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &harness{srv: srv, conn: conn, tel: tel}
}

func adminCtx(ctx context.Context, authz string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", authz)
}

func errorInfo(err error) *errdetails.ErrorInfo {
	st, ok := status.FromError(err)
	if !ok {
		return nil
	}
	for _, d := range st.Details() {
		if ei, ok := d.(*errdetails.ErrorInfo); ok {
			return ei
		}
	}
	return nil
}

// --- тесты ---

func TestAdminMethodsMapDomainErrorsToCodes(t *testing.T) {
	okCmd := model.Command{ID: cmdID, RouterID: routerID, Type: model.TypeReboot, Status: model.StatusNew}
	cases := []struct {
		name       string
		reqTimeout time.Duration
		call       func(ctx context.Context, c routerv1.RouterAdminServiceClient) error
		admin      *fakeAdmin
		wantCode   codes.Code
		wantMsg    string
		wantReason string
		forbidden  string
	}{
		{
			name: "create: неверное поле — INVALID_ARGUMENT с полем",
			call: createCall,
			admin: &fakeAdmin{create: func(context.Context, model.NewCommand) (model.Command, bool, error) {
				return model.Command{}, false, &model.InvalidFieldError{Field: "router_id", Rule: "правило"}
			}},
			wantCode: codes.InvalidArgument, wantMsg: "router_id",
		},
		{
			name: "create: запись точно не выполнена — UNAVAILABLE, COMMAND_NOT_CREATED",
			call: createCall,
			admin: &fakeAdmin{create: func(context.Context, model.NewCommand) (model.Command, bool, error) {
				return model.Command{}, false, model.ErrCommandNotCreated
			}},
			wantCode: codes.Unavailable, wantMsg: "storage unavailable", wantReason: "COMMAND_NOT_CREATED",
		},
		{
			name: "create: результат неизвестен — UNAVAILABLE, RESULT_UNKNOWN",
			call: createCall,
			admin: &fakeAdmin{create: func(context.Context, model.NewCommand) (model.Command, bool, error) {
				return model.Command{}, false, model.ErrResultUnknown
			}},
			wantCode: codes.Unavailable, wantMsg: "storage unavailable", wantReason: "RESULT_UNKNOWN",
		},
		{
			name:       "create: срок истёк после записи — DEADLINE_EXCEEDED, RESULT_UNKNOWN",
			reqTimeout: 100 * time.Millisecond,
			call:       createCall,
			admin: &fakeAdmin{create: func(ctx context.Context, _ model.NewCommand) (model.Command, bool, error) {
				<-ctx.Done()
				return model.Command{}, false, model.ErrResultUnknown
			}},
			wantCode: codes.DeadlineExceeded, wantMsg: "deadline exceeded", wantReason: "RESULT_UNKNOWN",
		},
		{
			name: "get: нет команды — NOT_FOUND",
			call: getCall,
			admin: &fakeAdmin{get: func(context.Context, string) (model.Command, error) {
				return model.Command{}, model.ErrNotFound
			}},
			wantCode: codes.NotFound,
		},
		{
			name: "get: хранилище недоступно — UNAVAILABLE без подробностей",
			call: getCall,
			admin: &fakeAdmin{get: func(context.Context, string) (model.Command, error) {
				return model.Command{}, model.ErrStorageUnavailable
			}},
			wantCode: codes.Unavailable, wantMsg: "storage unavailable",
		},
		{
			name: "get: неверный command_id — INVALID_ARGUMENT с полем",
			call: getCall,
			admin: &fakeAdmin{get: func(context.Context, string) (model.Command, error) {
				return model.Command{}, &model.InvalidFieldError{Field: "command_id", Rule: "нужен UUID"}
			}},
			wantCode: codes.InvalidArgument, wantMsg: "command_id",
		},
		{
			name: "get: паника — INTERNAL, текст паники не уходит клиенту",
			call: getCall,
			admin: &fakeAdmin{get: func(context.Context, string) (model.Command, error) {
				panic("sql: секретный текст")
			}},
			wantCode: codes.Internal, wantMsg: "internal error", forbidden: "секретный",
		},
		{
			name: "get: успех — команда возвращена",
			call: getCall,
			admin: &fakeAdmin{get: func(context.Context, string) (model.Command, error) {
				return okCmd, nil
			}},
			wantCode: codes.OK,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := start(t, startOpts{admin: c.admin, reqTimeout: c.reqTimeout})
			client := routerv1.NewRouterAdminServiceClient(h.conn)
			ctx, cancel := context.WithTimeout(adminCtx(context.Background(), adminAuthz), 5*time.Second)
			defer cancel()

			err := c.call(ctx, client)
			if got := status.Code(err); got != c.wantCode {
				t.Fatalf("код = %v, want %v (err=%v)", got, c.wantCode, err)
			}
			if c.wantMsg != "" && !strings.Contains(status.Convert(err).Message(), c.wantMsg) {
				t.Fatalf("сообщение %q не содержит %q", status.Convert(err).Message(), c.wantMsg)
			}
			if c.forbidden != "" && strings.Contains(status.Convert(err).Message(), c.forbidden) {
				t.Fatalf("сообщение раскрывает внутренности: %q", status.Convert(err).Message())
			}
			if c.wantReason != "" {
				ei := errorInfo(err)
				if ei == nil || ei.GetReason() != c.wantReason || ei.GetDomain() != domainName {
					t.Fatalf("ErrorInfo = %v, want reason %s domain %s", ei, c.wantReason, domainName)
				}
			}
		})
	}
}

func createCall(ctx context.Context, c routerv1.RouterAdminServiceClient) error {
	_, err := c.CreateCommand(ctx, &routerv1.CreateCommandRequest{
		RouterId: routerID, Type: routerv1.CommandType_COMMAND_TYPE_REBOOT, RequestId: "req-1",
	})
	return err
}

func getCall(ctx context.Context, c routerv1.RouterAdminServiceClient) error {
	_, err := c.GetCommand(ctx, &routerv1.GetCommandRequest{CommandId: cmdID})
	return err
}

func findCall(ctx context.Context, c routerv1.RouterAdminServiceClient) error {
	_, err := c.FindCommandByRequestId(ctx, &routerv1.FindCommandByRequestIdRequest{RouterId: routerID, RequestId: "req-1"})
	return err
}

func cancelCall(ctx context.Context, c routerv1.RouterAdminServiceClient) error {
	_, err := c.CancelCommand(ctx, &routerv1.CancelCommandRequest{CommandId: cmdID})
	return err
}

func TestFindAndCancelMapDomainResults(t *testing.T) {
	createdAt := time.Unix(100, 0)
	var gotRouter, gotRequest, gotCommand string
	admin := &fakeAdmin{
		find: func(_ context.Context, rid, requestID string) (model.Command, error) {
			gotRouter, gotRequest = rid, requestID
			return model.Command{ID: cmdID, RouterID: rid, Type: model.TypeUpdateAgent, Status: model.StatusNew, CreatedAt: createdAt}, nil
		},
		cancel: func(_ context.Context, commandID string) (model.Command, error) {
			gotCommand = commandID
			return model.Command{ID: commandID, Status: model.StatusCancelled}, nil
		},
	}
	h := start(t, startOpts{admin: admin})
	client := routerv1.NewRouterAdminServiceClient(h.conn)

	found, err := client.FindCommandByRequestId(adminCtx(context.Background(), adminAuthz), &routerv1.FindCommandByRequestIdRequest{
		RouterId: routerID, RequestId: "req-1",
	})
	if err != nil {
		t.Fatalf("FindCommandByRequestId: %v", err)
	}
	if gotRouter != routerID || gotRequest != "req-1" || found.GetCommand().GetCommandId() != cmdID ||
		found.GetCommand().GetStatus() != routerv1.CommandStatus_COMMAND_STATUS_NEW || !found.GetCommand().GetCreatedAt().AsTime().Equal(createdAt) {
		t.Fatalf("lookup input/response = (%q,%q)/%v", gotRouter, gotRequest, found)
	}

	cancelled, err := client.CancelCommand(adminCtx(context.Background(), adminAuthz), &routerv1.CancelCommandRequest{CommandId: cmdID})
	if err != nil || gotCommand != cmdID || cancelled.GetStatus() != routerv1.CommandStatus_COMMAND_STATUS_CANCELLED {
		t.Fatalf("cancel input/response = %q/%v, err=%v", gotCommand, cancelled, err)
	}
}

func TestFindAndCancelMapDomainErrors(t *testing.T) {
	tests := []struct {
		name string
		call func(context.Context, routerv1.RouterAdminServiceClient) error
		admin *fakeAdmin
		want codes.Code
	}{
		{"lookup not found", findCall, &fakeAdmin{find: func(context.Context, string, string) (model.Command, error) { return model.Command{}, model.ErrNotFound }}, codes.NotFound},
		{"lookup invalid router", findCall, &fakeAdmin{find: func(context.Context, string, string) (model.Command, error) { return model.Command{}, &model.InvalidFieldError{Field: "router_id", Rule: "invalid"} }}, codes.InvalidArgument},
		{"lookup unavailable", findCall, &fakeAdmin{find: func(context.Context, string, string) (model.Command, error) { return model.Command{}, model.ErrStorageUnavailable }}, codes.Unavailable},
		{"cancel not found", cancelCall, &fakeAdmin{cancel: func(context.Context, string) (model.Command, error) { return model.Command{}, model.ErrNotFound }}, codes.NotFound},
		{"cancel already issued", cancelCall, &fakeAdmin{cancel: func(context.Context, string) (model.Command, error) { return model.Command{}, model.ErrAlreadyIssued }}, codes.FailedPrecondition},
		{"cancel invalid id", cancelCall, &fakeAdmin{cancel: func(context.Context, string) (model.Command, error) { return model.Command{}, &model.InvalidFieldError{Field: "command_id", Rule: "invalid"} }}, codes.InvalidArgument},
		{"cancel unavailable", cancelCall, &fakeAdmin{cancel: func(context.Context, string) (model.Command, error) { return model.Command{}, model.ErrStorageUnavailable }}, codes.Unavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := start(t, startOpts{admin: tt.admin})
			err := tt.call(adminCtx(context.Background(), adminAuthz), routerv1.NewRouterAdminServiceClient(h.conn))
			if got := status.Code(err); got != tt.want {
				t.Fatalf("код = %v, want %v (err=%v)", got, tt.want, err)
			}
		})
	}
}

func TestCreateCommandMapsRequestAndResponseFields(t *testing.T) {
	var got model.NewCommand
	saved := model.Command{
		ID: cmdID, RouterID: routerID, Type: model.TypeUpdateAgent, Params: map[string]string{"version": "2.1"},
		RequestID: "req-7", Status: model.StatusFailed, FailureReason: model.FailureTimeout,
		ResultMessage: "текст", CreatedAt: time.Unix(100, 0), SentAt: time.Unix(110, 0), FinishedAt: time.Unix(170, 0),
	}
	h := start(t, startOpts{admin: &fakeAdmin{create: func(_ context.Context, in model.NewCommand) (model.Command, bool, error) {
		got = in
		return saved, false, nil
	}}})

	resp, err := routerv1.NewRouterAdminServiceClient(h.conn).CreateCommand(
		adminCtx(context.Background(), adminAuthz),
		&routerv1.CreateCommandRequest{
			RouterId: routerID, Type: routerv1.CommandType_COMMAND_TYPE_UPDATE_AGENT,
			Params: map[string]string{"version": "2.1"}, RequestId: "req-7",
		})
	if err != nil {
		t.Fatalf("CreateCommand: %v", err)
	}
	if got.RouterID != routerID || got.Type != model.TypeUpdateAgent || got.RequestID != "req-7" || got.Params["version"] != "2.1" {
		t.Fatalf("вход домена = %+v", got)
	}
	if resp.GetCreated() {
		t.Fatalf("created = true, want false (повтор)")
	}
	c := resp.GetCommand()
	if c.GetStatus() != routerv1.CommandStatus_COMMAND_STATUS_FAILED ||
		c.GetFailureReason() != routerv1.FailureReason_FAILURE_REASON_TIMEOUT ||
		c.GetType() != routerv1.CommandType_COMMAND_TYPE_UPDATE_AGENT ||
		c.GetResultMessage() != "текст" || c.GetCommandId() != cmdID {
		t.Fatalf("ответ = %+v", c)
	}
	if c.GetFinishedAt().AsTime().Unix() != 170 || c.GetSentAt().AsTime().Unix() != 110 {
		t.Fatalf("время выдачи/завершения = %v / %v", c.GetSentAt(), c.GetFinishedAt())
	}
}

// Правка 1: created_by — client_id сервисного токена (data-model.md, NOT NULL).
func TestCreateCommandStoresServiceClientIDAsCreatedBy(t *testing.T) {
	var got model.NewCommand
	h := start(t, startOpts{admin: &fakeAdmin{create: func(_ context.Context, in model.NewCommand) (model.Command, bool, error) {
		got = in
		return model.Command{ID: cmdID, Status: model.StatusNew, CreatedAt: time.Unix(1, 0)}, true, nil
	}}})
	if _, err := routerv1.NewRouterAdminServiceClient(h.conn).CreateCommand(
		adminCtx(context.Background(), adminAuthz),
		&routerv1.CreateCommandRequest{RouterId: routerID, Type: routerv1.CommandType_COMMAND_TYPE_REBOOT, RequestId: "r"}); err != nil {
		t.Fatalf("CreateCommand: %v", err)
	}
	if got.CreatedBy != "router-manager-consumer" {
		t.Fatalf("created_by = %q, ожидалось client_id токена router-manager-consumer", got.CreatedBy)
	}
}

// Правка 1: защитная проверка — токен без client_id не должен дойти до записи (INTERNAL, строка в журнале).
func TestCreateCommandWithoutClientIDIsInternalAndNotStored(t *testing.T) {
	called := false
	var buf bytes.Buffer
	h := &adminHandler{
		svc: &fakeAdmin{create: func(context.Context, model.NewCommand) (model.Command, bool, error) {
			called = true
			return model.Command{}, false, nil
		}},
		logger: slog.New(slog.NewTextHandler(&buf, nil)),
	}
	_, err := h.CreateCommand(context.Background(), &routerv1.CreateCommandRequest{
		RouterId: routerID, Type: routerv1.CommandType_COMMAND_TYPE_REBOOT, RequestId: "r"})
	if status.Code(err) != codes.Internal || status.Convert(err).Message() != "internal error" {
		t.Fatalf("ошибка = %v, ожидалось INTERNAL «internal error»", err)
	}
	if called {
		t.Fatal("команда записана без client_id")
	}
	if buf.Len() == 0 {
		t.Fatal("в журнале нет строки о пустом client_id")
	}
}

func TestCreateCommandMapsCreatedTrue(t *testing.T) {
	h := start(t, startOpts{admin: &fakeAdmin{create: func(context.Context, model.NewCommand) (model.Command, bool, error) {
		return model.Command{ID: cmdID, Status: model.StatusNew, CreatedAt: time.Unix(1, 0)}, true, nil
	}}})
	resp, err := routerv1.NewRouterAdminServiceClient(h.conn).CreateCommand(
		adminCtx(context.Background(), adminAuthz),
		&routerv1.CreateCommandRequest{RouterId: routerID, Type: routerv1.CommandType_COMMAND_TYPE_REBOOT, RequestId: "r"})
	if err != nil || !resp.GetCreated() || resp.GetCommand().GetStatus() != routerv1.CommandStatus_COMMAND_STATUS_NEW {
		t.Fatalf("resp = %v, err = %v; want created=true, NEW", resp, err)
	}
}

func TestAdminRejectsMissingOrReaderTokenAndCountsFailures(t *testing.T) {
	h := start(t, startOpts{admin: &fakeAdmin{get: func(context.Context, string) (model.Command, error) {
		return model.Command{}, model.ErrNotFound
	}}})
	client := routerv1.NewRouterAdminServiceClient(h.conn)
	ctx := context.Background()

	if _, err := client.GetCommand(ctx, &routerv1.GetCommandRequest{CommandId: cmdID}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("без токена: код = %v, want Unauthenticated", status.Code(err))
	}
	if _, err := client.GetCommand(adminCtx(ctx, readerAuthz), &routerv1.GetCommandRequest{CommandId: cmdID}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("токен без роли: код = %v, want PermissionDenied", status.Code(err))
	}
	_, failures := h.tel.snapshot()
	if len(failures) != 2 || failures[0] != "unauthenticated" || failures[1] != "permission_denied" {
		t.Fatalf("причины отказов = %v, want [unauthenticated permission_denied]", failures)
	}
}

func TestTelemetryObservesCallCode(t *testing.T) {
	h := start(t, startOpts{admin: &fakeAdmin{get: func(context.Context, string) (model.Command, error) {
		return model.Command{}, model.ErrNotFound
	}}})
	_, _ = routerv1.NewRouterAdminServiceClient(h.conn).GetCommand(adminCtx(context.Background(), adminAuthz), &routerv1.GetCommandRequest{CommandId: cmdID})

	calls, _ := h.tel.snapshot()
	if got := calls["/iotplatform.router.v1.RouterAdminService/GetCommand"]; got != "NotFound" {
		t.Fatalf("код наблюдения = %q, want NotFound (calls=%v)", got, calls)
	}
}

func TestPollCommandResponseAndRouterIdentity(t *testing.T) {
	var gotRouter string
	created := time.Unix(50, 0)
	h := start(t, startOpts{agent: &fakeAgent{poll: func(_ context.Context, rid string) (service.PollResult, error) {
		gotRouter = rid
		cmd := model.Command{ID: cmdID, RouterID: rid, Type: model.TypeReboot, CreatedAt: created, Params: map[string]string{}}
		return service.PollResult{Command: &cmd, MorePending: true}, nil
	}}, dial: []grpc.DialOption{grpc.WithUnaryInterceptor(signer(testKeyring(t), routerID))}})

	resp, err := routerv1.NewRouterAgentServiceClient(h.conn).PollCommand(context.Background(), &routerv1.PollCommandRequest{})
	if err != nil {
		t.Fatalf("PollCommand: %v", err)
	}
	if gotRouter != routerID {
		t.Fatalf("router_id в обработчике = %q, want %q (из проверенной подписи)", gotRouter, routerID)
	}
	if resp.GetCommand().GetCommandId() != cmdID || !resp.GetMorePending() ||
		resp.GetCommand().GetType() != routerv1.CommandType_COMMAND_TYPE_REBOOT ||
		resp.GetCommand().GetCreatedAt().AsTime().Unix() != created.Unix() {
		t.Fatalf("ответ = %+v", resp)
	}
}

func TestPollCommandWithoutCommandIsOKWithoutField(t *testing.T) {
	h := start(t, startOpts{agent: &fakeAgent{poll: func(context.Context, string) (service.PollResult, error) {
		return service.PollResult{}, nil
	}}, dial: []grpc.DialOption{grpc.WithUnaryInterceptor(signer(testKeyring(t), routerID))}})

	resp, err := routerv1.NewRouterAgentServiceClient(h.conn).PollCommand(context.Background(), &routerv1.PollCommandRequest{})
	if err != nil {
		t.Fatalf("PollCommand: %v", err)
	}
	if resp.GetCommand() != nil || resp.GetMorePending() {
		t.Fatalf("ответ = %+v, want без command и без more_pending", resp)
	}
}

func TestReportResultMapsCodesAndStatus(t *testing.T) {
	cases := []struct {
		name     string
		report   func(ctx context.Context, routerID, commandID string, out model.Outcome, msg string) (model.Command, bool, error)
		wantCode codes.Code
		wantMsg  string
	}{
		{
			name: "команда NEW — FAILED_PRECONDITION",
			report: func(context.Context, string, string, model.Outcome, string) (model.Command, bool, error) {
				return model.Command{}, false, model.ErrCommandNotIssued
			},
			wantCode: codes.FailedPrecondition, wantMsg: "command not issued",
		},
		{
			name: "чужая или нет — NOT_FOUND",
			report: func(context.Context, string, string, model.Outcome, string) (model.Command, bool, error) {
				return model.Command{}, false, model.ErrNotFound
			},
			wantCode: codes.NotFound,
		},
		{
			name: "неверный outcome — INVALID_ARGUMENT с полем",
			report: func(context.Context, string, string, model.Outcome, string) (model.Command, bool, error) {
				return model.Command{}, false, &model.InvalidFieldError{Field: "outcome", Rule: "правило"}
			},
			wantCode: codes.InvalidArgument, wantMsg: "outcome",
		},
		{
			name: "хранилище недоступно — UNAVAILABLE",
			report: func(context.Context, string, string, model.Outcome, string) (model.Command, bool, error) {
				return model.Command{}, false, model.ErrStorageUnavailable
			},
			wantCode: codes.Unavailable, wantMsg: "storage unavailable",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := start(t, startOpts{agent: &fakeAgent{report: c.report}, dial: []grpc.DialOption{grpc.WithUnaryInterceptor(signer(testKeyring(t), routerID))}})
			_, err := routerv1.NewRouterAgentServiceClient(h.conn).ReportResult(context.Background(), &routerv1.ReportResultRequest{
				CommandId: cmdID, Outcome: routerv1.CommandOutcome_COMMAND_OUTCOME_FAILED, Message: "x",
			})
			if status.Code(err) != c.wantCode || !strings.Contains(status.Convert(err).Message(), c.wantMsg) {
				t.Fatalf("err = %v, want код %v с текстом %q", err, c.wantCode, c.wantMsg)
			}
		})
	}
}

func TestReportResultReturnsStatusAndApplied(t *testing.T) {
	h := start(t, startOpts{agent: &fakeAgent{report: func(_ context.Context, rid, _ string, out model.Outcome, msg string) (model.Command, bool, error) {
		if rid != routerID || out != model.OutcomeSuccess || msg != "готово" {
			t.Errorf("вход = %q %q %q", rid, out, msg)
		}
		return model.Command{Status: model.StatusSuccess}, true, nil
	}}, dial: []grpc.DialOption{grpc.WithUnaryInterceptor(signer(testKeyring(t), routerID))}})

	resp, err := routerv1.NewRouterAgentServiceClient(h.conn).ReportResult(context.Background(), &routerv1.ReportResultRequest{
		CommandId: cmdID, Outcome: routerv1.CommandOutcome_COMMAND_OUTCOME_SUCCESS, Message: "готово",
	})
	if err != nil || resp.GetStatus() != routerv1.CommandStatus_COMMAND_STATUS_SUCCESS || !resp.GetApplied() {
		t.Fatalf("resp = %v, err = %v; want SUCCESS, applied", resp, err)
	}
}

func TestRouterCallsNeedValidSignature(t *testing.T) {
	kr := testKeyring(t)
	h := start(t, startOpts{agent: &fakeAgent{
		poll: func(context.Context, string) (service.PollResult, error) { return service.PollResult{}, nil },
		report: func(context.Context, string, string, model.Outcome, string) (model.Command, bool, error) {
			return model.Command{Status: model.StatusFailed}, true, nil
		},
	}})
	agent := routerv1.NewRouterAgentServiceClient(h.conn)

	if _, err := agent.PollCommand(context.Background(), &routerv1.PollCommandRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("без подписи: код = %v, want Unauthenticated", status.Code(err))
	}

	// Подпись одного запроса, повтор того же запроса — отказ (одноразовость).
	meta, err := kr.Sign(routerauth.Call{FullMethod: "/iotplatform.router.v1.RouterAgentService/PollCommand", RouterID: routerID}, time.Now())
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	ctx := withMeta(context.Background(), meta)
	if _, err := agent.PollCommand(ctx, &routerv1.PollCommandRequest{}); err != nil {
		t.Fatalf("первый вызов с подписью: %v", err)
	}
	if _, err := agent.PollCommand(ctx, &routerv1.PollCommandRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("повтор подписи: код = %v, want Unauthenticated", status.Code(err))
	}

	// Подмена outcome после подписи: подпись не сходится.
	signedSuccess, err := kr.Sign(routerauth.Call{
		FullMethod: "/iotplatform.router.v1.RouterAgentService/ReportResult", RouterID: routerID,
		Body: routerauth.Body{CommandID: cmdID, Outcome: routerv1.CommandOutcome_COMMAND_OUTCOME_SUCCESS.String(), Message: "m"},
	}, time.Now())
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	_, err = agent.ReportResult(withMeta(context.Background(), signedSuccess), &routerv1.ReportResultRequest{
		CommandId: cmdID, Outcome: routerv1.CommandOutcome_COMMAND_OUTCOME_FAILED, Message: "m",
	})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("подмена outcome: код = %v, want Unauthenticated", status.Code(err))
	}
}

func TestRequestDeadlineIsMinimumOfClientAndServer(t *testing.T) {
	var mu sync.Mutex
	var got []time.Duration
	record := func(ctx context.Context) {
		mu.Lock()
		defer mu.Unlock()
		if d, ok := ctx.Deadline(); ok {
			got = append(got, time.Until(d))
		} else {
			got = append(got, -1)
		}
	}
	h := start(t, startOpts{reqTimeout: defaultReqTime, agent: &fakeAgent{poll: func(ctx context.Context, _ string) (service.PollResult, error) {
		record(ctx)
		return service.PollResult{}, nil
	}}, dial: []grpc.DialOption{grpc.WithUnaryInterceptor(signer(testKeyring(t), routerID))}})
	agent := routerv1.NewRouterAgentServiceClient(h.conn)

	// Клиент без срока: срок обработки — ROUTER_REQUEST_TIMEOUT.
	if _, err := agent.PollCommand(context.Background(), &routerv1.PollCommandRequest{}); err != nil {
		t.Fatalf("PollCommand без срока: %v", err)
	}
	// Клиент с меньшим сроком: остаётся его срок.
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if _, err := agent.PollCommand(ctx, &routerv1.PollCommandRequest{}); err != nil {
		t.Fatalf("PollCommand со сроком клиента: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2 {
		t.Fatalf("обработчиков вызвано %d, want 2", len(got))
	}
	if got[0] < 1500*time.Millisecond || got[0] > defaultReqTime {
		t.Fatalf("срок без клиента = %v, want ≈ %v", got[0], defaultReqTime)
	}
	if got[1] <= 0 || got[1] > 500*time.Millisecond {
		t.Fatalf("срок клиента 500 мс: обработчик видит %v", got[1])
	}
}

func TestPanicInAgentDoesNotStopServer(t *testing.T) {
	calls := 0
	h := start(t, startOpts{agent: &fakeAgent{poll: func(context.Context, string) (service.PollResult, error) {
		calls++
		if calls == 1 {
			panic("внутренняя ошибка")
		}
		return service.PollResult{}, nil
	}}, dial: []grpc.DialOption{grpc.WithUnaryInterceptor(signer(testKeyring(t), routerID))}})
	agent := routerv1.NewRouterAgentServiceClient(h.conn)

	if _, err := agent.PollCommand(context.Background(), &routerv1.PollCommandRequest{}); status.Code(err) != codes.Internal {
		t.Fatalf("паника: код = %v, want Internal", status.Code(err))
	}
	if _, err := agent.PollCommand(context.Background(), &routerv1.PollCommandRequest{}); err != nil {
		t.Fatalf("после паники сервер не отвечает: %v", err)
	}
}

func TestHealthIsServingAfterStart(t *testing.T) {
	h := start(t, startOpts{})
	hc := grpc_health_v1.NewHealthClient(h.conn)
	for _, svc := range []string{"", "iotplatform.router.v1.RouterAdminService", "iotplatform.router.v1.RouterAgentService"} {
		resp, err := hc.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{Service: svc})
		if err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
			t.Fatalf("health(%q) = %v, %v; want SERVING", svc, resp.GetStatus(), err)
		}
	}
}

func TestReflectionFollowsFlag(t *testing.T) {
	const refl = "grpc.reflection.v1.ServerReflection"
	on := start(t, startOpts{reflection: true})
	if _, ok := on.srv.srv.GetServiceInfo()[refl]; !ok {
		t.Fatalf("при ROUTER_GRPC_REFLECTION=true отражение не зарегистрировано")
	}
	off := start(t, startOpts{reflection: false})
	if _, ok := off.srv.srv.GetServiceInfo()[refl]; ok {
		t.Fatalf("при ROUTER_GRPC_REFLECTION=false отражение зарегистрировано")
	}
}

// Ошибка ответа не должна содержать текст внутренних ошибок errors.Is-цепочки: проверка на типах.
func TestCodeOfWrappedDomainErrors(t *testing.T) {
	wrapped := errors.Join(errors.New("sql: x"), model.ErrNotFound)
	h := start(t, startOpts{admin: &fakeAdmin{get: func(context.Context, string) (model.Command, error) {
		return model.Command{}, wrapped
	}}})
	_, err := routerv1.NewRouterAdminServiceClient(h.conn).GetCommand(adminCtx(context.Background(), adminAuthz), &routerv1.GetCommandRequest{CommandId: cmdID})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("код = %v, want NotFound", status.Code(err))
	}
	if strings.Contains(status.Convert(err).Message(), "sql") {
		t.Fatalf("сообщение раскрывает внутренности: %q", status.Convert(err).Message())
	}
}
