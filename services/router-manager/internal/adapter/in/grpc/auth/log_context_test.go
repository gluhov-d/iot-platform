package auth

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

// ctxCaptureHandler запоминает, был ли в контексте записи журнала спан: по нему обработчик сервиса
// добавляет traceId и spanId (FR-023).
type ctxCaptureHandler struct {
	mu      sync.Mutex
	records int
	traced  int
}

func (h *ctxCaptureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *ctxCaptureHandler) Handle(ctx context.Context, _ slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records++
	if trace.SpanContextFromContext(ctx).IsValid() {
		h.traced++
	}
	return nil
}

func (h *ctxCaptureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *ctxCaptureHandler) WithGroup(string) slog.Handler      { return h }

// expectAllTraced — записи есть, и каждая сделана с контекстом запроса (со спаном).
func (h *ctxCaptureHandler) expectAllTraced(t *testing.T) {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.records == 0 {
		t.Fatal("причина отказа не записана в журнал")
	}
	if h.traced != h.records {
		t.Fatalf("записей без контекста запроса: %d из %d — в строке не будет traceId", h.records-h.traced, h.records)
	}
}

// spanContext — контекст со спаном сервера, как его создаёт otelgrpc до перехватчиков.
func spanContext(parent context.Context) context.Context {
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{0x0a, 0x0b, 0x0c, 0x01},
		SpanID:     trace.SpanID{0x0d, 0x0e, 0x01},
		TraceFlags: trace.FlagsSampled,
	})
	return trace.ContextWithSpanContext(parent, sc)
}

func TestRouterInterceptor_RejectionLogHasRequestTrace(t *testing.T) {
	tests := []struct {
		name string
		meta func(h *routerHarness) routerauth.Meta
		code codes.Code
	}{
		{
			name: "метаданных нет",
			meta: func(*routerHarness) routerauth.Meta { return routerauth.Meta{} },
			code: codes.Unauthenticated,
		},
		{
			name: "подпись другим мастер-ключом",
			meta: func(h *routerHarness) routerauth.Meta {
				other, _ := routerauth.NewKeyring(map[string][]byte{"k1": []byte("other-master")}, "k1", time.Minute)
				forged, _ := other.Sign(routerauth.Call{FullMethod: routerPollMethod, RouterID: routerTestID}, h.clock.Now())
				return forged
			},
			code: codes.Unauthenticated,
		},
		{
			name: "повтор подписи",
			meta: func(h *routerHarness) routerauth.Meta {
				m := h.signedPoll(t)
				if _, err := h.sendPoll(h.ic, metaContext(m)); err != nil {
					t.Fatalf("первый вызов с подписью отклонён: %v", err)
				}
				return m
			},
			code: codes.Unauthenticated,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newRouterHarness(t)
			m := tt.meta(h)
			capture := &ctxCaptureHandler{}
			ic := NewRouterInterceptor(h.keyring, h.guard, h.clock, slog.New(capture))
			_, err := h.sendPoll(ic, spanContext(metaContext(m)))
			expectCode(t, err, tt.code)
			capture.expectAllTraced(t)
		})
	}
}

// Журнал проверки одноразовости (ReplayGuard): недоступность хранилищ пишется с контекстом запроса.
func TestReplayGuard_StoreErrorLogHasRequestTrace(t *testing.T) {
	tests := []struct {
		name      string
		redisDown bool
		pgDown    bool
		wantErr   bool
		wantCode  codes.Code
	}{
		{name: "Redis недоступен", redisDown: true},
		{name: "оба хранилища недоступны", redisDown: true, pgDown: true, wantErr: true, wantCode: codes.Unavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newRouterHarness(t)
			h.redis.setDown(tt.redisDown)
			h.pg.setDown(tt.pgDown)
			capture := &ctxCaptureHandler{}
			guard := NewReplayGuard(ReplayConfig{TTL: replayTTL, ModePoll: testModePoll}, h.redis, h.pg, h.modes, h.clock, h.metrics, slog.New(capture))
			guard.setSleep(noSleep)
			guard.RefreshMode(context.Background())
			ic := NewRouterInterceptor(h.keyring, guard, h.clock, slog.New(&ctxCaptureHandler{}))
			_, err := h.sendPoll(ic, spanContext(metaContext(h.signedPoll(t))))
			if tt.wantErr {
				expectCode(t, err, tt.wantCode)
			} else if err != nil {
				t.Fatalf("Redis недоступен, PostgreSQL принимает: %v", err)
			}
			capture.expectAllTraced(t)
		})
	}
}

func TestVerifier_RejectionLogHasRequestTrace(t *testing.T) {
	tests := []struct {
		name   string
		method string
		authz  func(f *jwtFixture) string
		code   codes.Code
	}{
		{name: "нет токена", method: methodCreate, authz: func(*jwtFixture) string { return "" }, code: codes.Unauthenticated},
		{
			name:   "токен чужим ключом",
			method: methodCreate,
			authz: func(f *jwtFixture) string {
				return "Bearer " + signRS256(t, f.foreign, testKID, serviceClaims(time.Now(), "commands.write"))
			},
			code: codes.Unauthenticated,
		},
		{
			name:   "нет роли",
			method: methodCreate,
			authz: func(f *jwtFixture) string {
				return "Bearer " + signRS256(t, f.signing, testKID, serviceClaims(time.Now()))
			},
			code: codes.PermissionDenied,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newJWTFixture(t)
			capture := &ctxCaptureHandler{}
			f.verifier.logger = slog.New(capture)
			ctx := context.Background()
			if a := tt.authz(f); a != "" {
				ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", a))
			}
			_, err := f.verifier.UnaryInterceptor()(spanContext(ctx), struct{}{},
				&grpc.UnaryServerInfo{FullMethod: tt.method},
				func(context.Context, any) (any, error) { return nil, nil })
			expectCode(t, err, tt.code)
			capture.expectAllTraced(t)
		})
	}
}
