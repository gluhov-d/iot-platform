package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
)

func envOf(kv map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := kv[k]
		return v, ok
	}
}

// startHealth поднимает gRPC-сервер со службой здоровья на свободном порту; общий статус — st.
func startHealth(t *testing.T, st grpc_health_v1.HealthCheckResponse_ServingStatus) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	hs := health.NewServer()
	hs.SetServingStatus("", st)
	srv := grpc.NewServer()
	grpc_health_v1.RegisterHealthServer(srv, hs)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return strconv.Itoa(lis.Addr().(*net.TCPAddr).Port)
}

// freePort — порт, на котором сейчас никто не слушает.
func freePort(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := strconv.Itoa(lis.Addr().(*net.TCPAddr).Port)
	_ = lis.Close()
	return port
}

// T024 / R10: коды выхода healthcheck — 0 при SERVING, 1 при NOT_SERVING и при порту без слушателя.
func TestHealthcheckExitCodes(t *testing.T) {
	cases := []struct {
		name string
		port func(t *testing.T) string
		want int
	}{
		{"SERVING — код 0", func(t *testing.T) string { return startHealth(t, grpc_health_v1.HealthCheckResponse_SERVING) }, 0},
		{"NOT_SERVING — код 1", func(t *testing.T) string { return startHealth(t, grpc_health_v1.HealthCheckResponse_NOT_SERVING) }, 1},
		{"порт не слушается — код 1", freePort, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			env := envOf(map[string]string{"ROUTER_MANAGER_GRPC_PORT": tc.port(t)})
			if got := run([]string{"healthcheck"}, env, &stdout, &stderr); got != tc.want {
				t.Fatalf("код выхода %d, ожидалось %d (stderr: %q)", got, tc.want, stderr.String())
			}
		})
	}
}

// Без порта healthcheck не знает, куда идти: код 1 и имя переменной в stderr, без значений.
func TestHealthcheckWithoutPortNamesVariable(t *testing.T) {
	var stderr bytes.Buffer
	if got := run([]string{"healthcheck"}, envOf(nil), io.Discard, &stderr); got != 1 {
		t.Fatalf("код выхода %d, ожидалось 1", got)
	}
	if !strings.Contains(stderr.String(), "ROUTER_MANAGER_GRPC_PORT") {
		t.Fatalf("stderr не называет переменную: %q", stderr.String())
	}
}

// serve без окружения: отказ старта с именем первой отсутствующей переменной, код ≠ 0.
func TestServeWithoutConfigFailsNamingVariable(t *testing.T) {
	var stderr bytes.Buffer
	if got := run([]string{"serve"}, envOf(nil), io.Discard, &stderr); got == 0 {
		t.Fatal("serve без конфигурации вернул 0")
	}
	if !strings.Contains(stderr.String(), "ROUTER_MANAGER_GRPC_PORT") {
		t.Fatalf("stderr не называет переменную: %q", stderr.String())
	}
}

func TestUnknownSubcommandFails(t *testing.T) {
	var stderr bytes.Buffer
	if got := run([]string{"что-то"}, envOf(nil), io.Discard, &stderr); got == 0 {
		t.Fatal("неизвестная подкоманда вернула 0")
	}
}

// /health/live — 200, пока процесс жив, независимо от состояния зависимостей.
func TestLiveHandlerAlwaysOK(t *testing.T) {
	rec := httptest.NewRecorder()
	liveHandler(rec, httptest.NewRequest("GET", "/health/live", nil))
	if rec.Code != 200 {
		t.Fatalf("live = %d, ожидалось 200", rec.Code)
	}
}

// /health/ready — 200 только при SERVING и ответе базы на Ping; иначе 503.
func TestReadyHandler(t *testing.T) {
	cases := []struct {
		name    string
		serving bool
		ping    error
		want    int
	}{
		{"SERVING и база отвечает — 200", true, nil, 200},
		{"база не отвечает — 503", true, errors.New("база недоступна"), 503},
		{"gRPC не SERVING — 503", false, nil, 503},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := readyHandler(func() bool { return tc.serving },
				func(context.Context) error { return tc.ping }, 2*time.Second)
			rec := httptest.NewRecorder()
			h(rec, httptest.NewRequest("GET", "/health/ready", nil))
			if rec.Code != tc.want {
				t.Fatalf("ready = %d, ожидалось %d", rec.Code, tc.want)
			}
		})
	}
}

// Остановка: NOT_SERVING → GracefulStop → таймеры → HTTP → пулы и трассы (plan.md «Ключевые решения»).
func TestShutdownSequenceOrder(t *testing.T) {
	var steps []string
	s := stopper{
		setNotServing: func() { steps = append(steps, "not_serving") },
		grpcStop:      func(time.Duration) { steps = append(steps, "grpc") },
		stopLoops:     func() { steps = append(steps, "loops") },
		httpStop:      func(context.Context) error { steps = append(steps, "http"); return nil },
		closers: []closer{
			{"pool", func(context.Context) error { steps = append(steps, "pool"); return nil }},
			{"trace", func(context.Context) error { steps = append(steps, "trace"); return nil }},
		},
	}
	shutdownSequence(s, time.Second)
	want := []string{"not_serving", "grpc", "loops", "http", "pool", "trace"}
	if strings.Join(steps, ",") != strings.Join(want, ",") {
		t.Fatalf("порядок остановки %v, ожидалось %v", steps, want)
	}
}

// Таймер проходов: тикает, пока не отменён, и завершает горутину после отмены.
func TestEveryTicksUntilCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var n atomic.Int32
	var wg sync.WaitGroup
	wg.Add(1)
	go every(ctx, &wg, 5*time.Millisecond, time.Second, "test", slog.New(slog.DiscardHandler),
		func(context.Context) error { n.Add(1); return nil })

	deadline := time.Now().Add(2 * time.Second)
	for n.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if n.Load() < 3 {
		t.Fatalf("тиков %d за 2 с, ожидалось не меньше 3", n.Load())
	}
	cancel()
	wg.Wait()
	after := n.Load()
	time.Sleep(30 * time.Millisecond)
	if n.Load() != after {
		t.Fatal("после отмены таймер продолжил тикать")
	}
}

// Проход, который не возвращается, прерывается по сроку: контекст прохода несёт срок, следующий такт выполняется
// (Constitution IV: у каждого исходящего вызова есть тайм-аут; зависший запрос не останавливает фоновый проход навсегда).
func TestEveryBoundsTickByTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var started, expired atomic.Int32
	var wg sync.WaitGroup
	wg.Add(1)
	go every(ctx, &wg, 5*time.Millisecond, 20*time.Millisecond, "test", slog.New(slog.DiscardHandler),
		func(c context.Context) error {
			started.Add(1)
			if _, ok := c.Deadline(); !ok {
				<-ctx.Done() // без срока проход не вернулся бы до отмены всего таймера
				return ctx.Err()
			}
			<-c.Done()
			expired.Add(1)
			return c.Err()
		})

	deadline := time.Now().Add(2 * time.Second)
	for expired.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if expired.Load() < 2 {
		t.Fatalf("проходов, прерванных по сроку: %d (начато %d) за 2 с, ожидалось не меньше 2", expired.Load(), started.Load())
	}
	cancel()
	wg.Wait()
}

// FR-027: /debug/pprof/ есть на порту метрик только при ROUTER_PPROF_ENABLED=true; /metrics и проверки живости — всегда.
func TestOpsMuxPprofOnlyWhenEnabled(t *testing.T) {
	cases := []struct {
		name    string
		enabled bool
		want    int
	}{{"выключен", false, 404}, {"включён", true, 200}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mux := newOpsMux(http.NotFoundHandler(), func() bool { return true }, func(context.Context) error { return nil }, time.Second, tc.enabled)
			for _, path := range []string{"/debug/pprof/", "/debug/pprof/cmdline"} {
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
				if rec.Code != tc.want {
					t.Errorf("GET %s = %d, ожидалось %d", path, rec.Code, tc.want)
				}
			}
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest("GET", "/health/live", nil))
			if rec.Code != 200 {
				t.Errorf("/health/live = %d, ожидалось 200", rec.Code)
			}
		})
	}
}
