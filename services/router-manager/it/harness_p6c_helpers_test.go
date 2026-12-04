//go:build integration

package it

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/gluhov-d/iot-platform/services/router-manager/emulator"
	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

// Помощники сценариев P6c: подписанные вызовы роутера, прямой клиент Redis для проверки ключей, трассировка в памяти.
// Каркас (harness_*_test.go) не меняется.

// Полные имена методов роутера — как в строке подписи (data-model.md).
const (
	p6cPollMethod   = "/iotplatform.router.v1.RouterAgentService/PollCommand"
	p6cReportMethod = "/iotplatform.router.v1.RouterAgentService/ReportResult"
)

// p6cRouterID — идентификатор роутера, уникальный на прогон: Redis и база общие для пакета.
func p6cRouterID(prefix string) string { return prefix + "-" + randToken(4) }

// p6cDialAgent — клиент RouterAgentService к экземпляру; соединение закрывает t.Cleanup.
func p6cDialAgent(t *testing.T, addr string) routerv1.RouterAgentServiceClient {
	t.Helper()
	conn, err := grpc.NewClient("dns:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("клиент роутера: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return routerv1.NewRouterAgentServiceClient(conn)
}

// p6cSign подписывает вызов роутера ключом (заголовки x-router-*, новый nonce на каждый вызов; R17, ADR-0023).
func p6cSign(t *testing.T, kr routerauth.Keyring, method, router string, body routerauth.Body) metadata.MD {
	t.Helper()
	md, err := emulator.SignMetadata(kr, routerauth.Call{FullMethod: method, RouterID: router, Body: body}, time.Now())
	if err != nil {
		t.Fatalf("подпись вызова: %v", err)
	}
	return md
}

// p6cCtx — контекст вызова с заголовками и сроком 5 с.
func p6cCtx(md metadata.MD) (context.Context, context.CancelFunc) {
	return p6cCtxWithin(md, 5*time.Second)
}

// p6cCtxWithin — контекст вызова с заголовками и заданным сроком.
func p6cCtxWithin(md metadata.MD, d time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	return metadata.NewOutgoingContext(ctx, md), cancel
}

// p6cPoll — опрос роутера с новой подписью.
func p6cPoll(t *testing.T, cli routerv1.RouterAgentServiceClient, kr routerauth.Keyring, router string) (*routerv1.PollCommandResponse, error) {
	t.Helper()
	return p6cPollMD(cli, p6cSign(t, kr, p6cPollMethod, router, routerauth.Body{}))
}

// p6cPollMD — опрос с готовыми заголовками подписи (повтор того же запроса — тот же md).
func p6cPollMD(cli routerv1.RouterAgentServiceClient, md metadata.MD) (*routerv1.PollCommandResponse, error) {
	ctx, cancel := p6cCtx(md)
	defer cancel()
	return cli.PollCommand(ctx, &routerv1.PollCommandRequest{})
}

// p6cReport — ответ роутера с подписью, сделанной для того же итога (outcome и message в теле подписи).
func p6cReport(t *testing.T, cli routerv1.RouterAgentServiceClient, kr routerauth.Keyring, router, commandID string,
	outcome routerv1.CommandOutcome, msg string) (*routerv1.ReportResultResponse, error) {
	t.Helper()
	md := p6cSign(t, kr, p6cReportMethod, router, routerauth.Body{CommandID: commandID, Outcome: outcome.String(), Message: msg})
	ctx, cancel := p6cCtx(md)
	defer cancel()
	return cli.ReportResult(ctx, &routerv1.ReportResultRequest{CommandId: commandID, Outcome: outcome, Message: msg})
}

// p6cCreate — CreateCommand с токеном; при ошибке тест падает.
func p6cCreate(t *testing.T, admin routerv1.RouterAdminServiceClient, tok, router string) *routerv1.CreateCommandResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(withToken(context.Background(), tok), 5*time.Second)
	defer cancel()
	resp, err := admin.CreateCommand(ctx, createReq(router))
	if err != nil {
		t.Fatalf("CreateCommand(%s): %v", router, err)
	}
	return resp
}

// p6cRedisDirect — прямой клиент к мастеру Redis: проверка ключей в тесте, не через сервис. Не вызывать на паузе.
func p6cRedisDirect(t *testing.T) *goredis.Client {
	t.Helper()
	c := goredis.NewClient(&goredis.Options{Addr: stk.redisMasterAddr, Password: stk.redisPass})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// p6cKeyExists — 1, если ключ есть, иначе 0 (прямой клиент).
func p6cKeyExists(t *testing.T, c *goredis.Client, key string) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	n, err := c.Exists(ctx, key).Result()
	if err != nil {
		t.Fatalf("EXISTS %s: %v", key, err)
	}
	return n
}

// Ключи негативного кэша (data-model.md, раздел «Redis»).
func p6cNoneKey(router string) string { return "router:cmd:none:v1:" + router }

// p6cSpanSnap — поля спана трассы в памяти, нужные сценариям.
type p6cSpanSnap struct {
	name, scope string
	traceID     string
	spanID      string
	parentID    string
	parentValid bool
	// background — спан фоновой подписки на сигналы потоков (Wake.Run, ADR-0028): стартует вне вызова, своя трасса.
	background bool
}

// p6cSpansOf — снимок спанов экспортёра в памяти.
func p6cSpansOf(exp *tracetest.InMemoryExporter) []p6cSpanSnap {
	var out []p6cSpanSnap
	for _, s := range exp.GetSpans() {
		out = append(out, p6cSpanSnap{
			name:        s.Name,
			scope:       s.InstrumentationScope.Name,
			traceID:     s.SpanContext.TraceID().String(),
			spanID:      s.SpanContext.SpanID().String(),
			parentID:    s.Parent.SpanID().String(),
			parentValid: s.Parent.IsValid(),
			background:  isWakeSpan(s.Attributes),
		})
	}
	return out
}

// p6cTracing — провайдер трасс в памяти, глобальный на пакет: экземпляры берут трассировщики при создании (T034).
var (
	p6cTraceOnce sync.Once
	p6cSpans     *tracetest.InMemoryExporter
)

func p6cTracing() *tracetest.InMemoryExporter {
	p6cTraceOnce.Do(func() {
		p6cSpans = tracetest.NewInMemoryExporter()
		otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(p6cSpans)))
	})
	return p6cSpans
}

// isWakeSpan — спан Redis, созданный фоновой подпиской Wake.Run: по атрибуту code.function (его ставит redisotel).
func isWakeSpan(attrs []attribute.KeyValue) bool {
	for _, a := range attrs {
		if string(a.Key) == "code.function" && strings.Contains(a.Value.Emit(), "(*Wake).Run") {
			return true
		}
	}
	return false
}
