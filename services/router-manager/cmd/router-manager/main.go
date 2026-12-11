// Программа router-manager: подкоманды serve (по умолчанию) и healthcheck (R10, для HEALTHCHECK образа).
// Сборка зависимостей — здесь; правила и ограничения — в internal/*.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"

	rgrpc "github.com/gluhov-d/iot-platform/services/router-manager/internal/adapter/in/grpc"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/adapter/in/grpc/auth"
	pgad "github.com/gluhov-d/iot-platform/services/router-manager/internal/adapter/out/postgres"
	redisad "github.com/gluhov-d/iot-platform/services/router-manager/internal/adapter/out/redis"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/config"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/service"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/observability"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

func main() {
	os.Exit(run(os.Args[1:], os.LookupEnv, os.Stdout, os.Stderr))
}

// run выбирает подкоманду и возвращает код выхода: 0 — успех, 1 — ошибка, 2 — неизвестная подкоманда.
func run(args []string, lookup func(string) (string, bool), stdout, stderr io.Writer) int {
	cmd := "serve"
	if len(args) > 0 {
		cmd = args[0]
	}
	switch cmd {
	case "serve":
		if err := serve(lookup, stdout); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	case "healthcheck":
		if err := healthcheck(lookup); err != nil {
			fmt.Fprintln(stderr, "healthcheck:", err)
			return 1
		}
		return 0
	default:
		fmt.Fprintf(stderr, "неизвестная подкоманда %q: serve или healthcheck\n", cmd)
		return 2
	}
}

// healthcheck обращается к gRPC health на localhost:ROUTER_MANAGER_GRPC_PORT. Срок ограничивает HEALTHCHECK образа
// (--timeout в Dockerfile): в коде тайм-аута нет, чтобы не зашивать число.
func healthcheck(lookup func(string) (string, bool)) error {
	port, ok := lookup("ROUTER_MANAGER_GRPC_PORT")
	if !ok || port == "" {
		return errors.New("переменная ROUTER_MANAGER_GRPC_PORT не задана")
	}
	conn, err := grpc.NewClient("localhost:"+port, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	resp, err := grpc_health_v1.NewHealthClient(conn).Check(context.Background(), &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		return err
	}
	if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		return fmt.Errorf("статус %s", resp.GetStatus())
	}
	return nil
}

// serve — основной режим: строгий старт, таймеры, два сервера, остановка по SIGTERM/SIGINT.
func serve(lookup func(string) (string, bool), stdout io.Writer) error {
	started := time.Now()
	cfg, err := config.Load(lookup)
	if err != nil {
		return err
	}
	logger := observability.NewLogger(stdout, cfg.Observability.LogLevel)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	// closers — ресурсы в порядке открытия; при ошибке старта закрываются в обратном порядке.
	var closers []closer
	fail := func(err error) error {
		closeAll(reversed(closers), logger)
		return err
	}

	shutdownTrace, err := observability.SetupTracing(ctx, cfg.Observability.OTLPEndpoint, cfg.Observability.ServiceName)
	if err != nil {
		return fail(err)
	}
	closers = append(closers, closer{"трассы", shutdownTrace})

	// Строгий старт: без ключей проверки токенов сервис не стартует (иначе молча отвергает все запросы администратора).
	verifier, err := auth.NewVerifier(ctx, auth.Config{
		Issuer:              cfg.Keycloak.IssuerURI,
		JWKSURL:             cfg.Keycloak.JWKSURI,
		Audience:            cfg.Keycloak.Audience,
		ClockSkew:           cfg.Keycloak.ClockSkew,
		JWKSReadTimeout:     cfg.Keycloak.JWKReadTimeout,
		JWKSRefreshInterval: cfg.Keycloak.JWKRefreshInterval,
	}, logger)
	if err != nil {
		logger.ErrorContext(ctx, "старт прерван: ключи проверки токенов не загружены", "event", "startup_failed",
			"reason", err.Error())
		return fail(err)
	}
	kr, err := routerauth.NewKeyring(cfg.Auth.Keys, cfg.Auth.CurrentKeyID, cfg.Auth.MaxSkew)
	if err != nil {
		return fail(err)
	}

	pool, err := pgad.NewPool(ctx, cfg.DB)
	if err != nil {
		return fail(err)
	}
	closers = append(closers, closer{"пул базы", func(context.Context) error { pool.Close(); return nil }})

	redisad.SetClientLogger(logger)
	rdb, err := redisad.NewFailoverClient(cfg.Redis, nil)
	if err != nil {
		return fail(err)
	}
	closers = append(closers, closer{"redis", func(context.Context) error { return rdb.Close() }})

	metrics := observability.NewMetrics()
	clock := systemClock{}
	repo := pgad.NewRepository(pool)
	events := pgad.NewEventStore(pool)
	cache := redisad.NewCache(rdb)

	cmds := service.NewCommandService(repo, cache, metrics, clock, uuidIDs{}, logger, service.Options{
		NegCacheEnabled: cfg.NegCache.Enabled,
		NegCacheTTL:     cfg.NegCache.TTL,
		GenTTL:          cfg.NegCache.GenTTL,
	})
	// Потоковая выдача (ADR-0028): одна подписка Redis на экземпляр (wake.Run в таймерах ниже), сигнал из Create.
	wake := redisad.NewWake(rdb, logger)
	cmds.WithWatch(service.WatchDeps{
		Wakeups:          wake,
		Notifier:         wake,
		Metrics:          metrics,
		FallbackInterval: cfg.Watch.FallbackInterval,
	})
	modes := pgad.NewModeStore(pool)
	guard := auth.NewReplayGuard(auth.ReplayConfig{TTL: cfg.Auth.ReplayTTL, ModePoll: cfg.Auth.ModePoll},
		redisad.NewReplay(rdb), pgad.NewReplayStore(pool), modes, clock, metrics, logger)
	// Отметка режима читается до приёма вызовов; её недоступность — не ошибка запуска: режим считается включённым.
	startCtx, cancelStart := context.WithTimeout(ctx, cfg.RequestTimeout)
	guard.RefreshMode(startCtx)
	cancelStart()

	srv := rgrpc.NewServer(rgrpc.Options{
		Admin:                cmds,
		Agent:                cmds,
		Auth:                 []grpc.UnaryServerInterceptor{verifier.UnaryInterceptor(), auth.NewRouterInterceptor(kr, guard, clock, logger)},
		AuthStream:           []grpc.StreamServerInterceptor{auth.NewRouterStreamInterceptor(kr, guard, clock, logger, cfg.RequestTimeout)},
		Watch:                cmds,
		WatchTelemetry:       metrics,
		WatchMaxStreams:      cfg.Watch.MaxStreams,
		WatchMaxDuration:     cfg.Watch.MaxDuration,
		WatchSendTimeout:     cfg.Watch.SendTimeout,
		KeepaliveTime:        cfg.KeepaliveTime,
		KeepaliveTimeout:     cfg.KeepaliveTimeout,
		Telemetry:            metrics,
		RequestTimeout:       cfg.RequestTimeout,
		MaxConcurrentStreams: cfg.MaxConcurrentStreams,
		Reflection:           cfg.GRPCReflection,
		Logger:               logger,
	})

	grpcLis, err := net.Listen("tcp", ":"+strconv.Itoa(cfg.GRPCPort))
	if err != nil {
		return fail(err)
	}
	httpLis, err := net.Listen("tcp", ":"+strconv.Itoa(cfg.MetricsPort))
	if err != nil {
		_ = grpcLis.Close()
		return fail(err)
	}

	// Состояние готовности для /health/ready: true между началом приёма gRPC и началом остановки.
	var serving atomic.Bool
	mux := newOpsMux(metrics.Handler(), serving.Load, pool.Ping, cfg.RequestTimeout, cfg.PprofEnabled)
	httpSrv := &http.Server{Handler: mux, ReadHeaderTimeout: cfg.RequestTimeout}

	// Таймеры живут дольше серверов: во время GracefulStop проходы ещё работают; останавливаются после него.
	loopCtx, stopLoops := context.WithCancel(context.Background())
	var loops sync.WaitGroup
	stuck := service.NewStuckScanner(repo, metrics, logger, cfg.CommandSentTimeout, cfg.Stuck.ScanBatch)
	publisher := service.NewEventPublisher(events, service.SlogEventLog{Handler: observability.NewEventHandler(stdout)}, logger, cfg.Events.PublishBatch)
	snapshot := service.NewSnapshot(repo, events, metrics, logger)
	loops.Add(5)
	go func() {
		defer loops.Done()
		wake.Run(loopCtx)
	}()
	go every(loopCtx, &loops, cfg.Stuck.ScanInterval, cfg.RequestTimeout, "зависшие", logger, func(c context.Context) error {
		_, err := stuck.Tick(c)
		return err
	})
	go every(loopCtx, &loops, cfg.Events.PublishInterval, cfg.RequestTimeout, "события", logger, func(c context.Context) error {
		_, err := publisher.Tick(c)
		return err
	})
	go every(loopCtx, &loops, cfg.Observability.StatusSnapshotInterval, cfg.RequestTimeout, "снимок", logger, snapshot.Tick)
	go every(loopCtx, &loops, cfg.Auth.ModePoll, cfg.RequestTimeout, "режим", logger, func(c context.Context) error {
		guard.RefreshMode(c)
		return nil
	})

	errc := make(chan error, 2)
	go func() {
		serving.Store(true)
		errc <- srv.Serve(grpcLis)
	}()
	go func() {
		if err := httpSrv.Serve(httpLis); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errc <- err
		}
	}()

	logger.InfoContext(ctx, "сервис запущен", "event", "startup", "startup_ms", time.Since(started).Milliseconds())
	var runErr error
	select {
	case <-ctx.Done():
		logger.InfoContext(ctx, "получен сигнал остановки", "event", "shutdown_signal")
	case runErr = <-errc:
		logger.ErrorContext(ctx, "сервер остановлен с ошибкой", "event", "server_failed", "reason", runErr.Error())
	}

	shutdownSequence(stopper{
		logger:        logger,
		setNotServing: func() { serving.Store(false) },
		grpcStop:      srv.Shutdown,
		stopLoops:     func() { stopLoops(); loops.Wait() },
		httpStop:      httpSrv.Shutdown,
		closers:       reversed(closers),
	}, cfg.ShutdownTimeout)
	logger.Info("сервис остановлен", "event", "stopped", "uptime_ms", time.Since(started).Milliseconds())
	return runErr
}

// systemClock — часы экземпляра (порты Clock домена и auth).
type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

// uuidIDs — идентификаторы команд: UUIDv7, упорядочены по времени (port.IDGenerator).
type uuidIDs struct{}

func (uuidIDs) NewID() (string, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", err
	}
	return id.String(), nil
}

// liveHandler — /health/live: 200, пока процесс жив.
// newOpsMux — HTTP-порт метрик: /metrics, проверки живости и готовности; /debug/pprof/ — только при ROUTER_PPROF_ENABLED (FR-027).
func newOpsMux(metrics http.Handler, serving func() bool, ping func(context.Context) error, timeout time.Duration, pprofEnabled bool) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics)
	mux.HandleFunc("/health/live", liveHandler)
	mux.HandleFunc("/health/ready", readyHandler(serving, ping, timeout))
	if pprofEnabled {
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}
	return mux
}

func liveHandler(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
}

// readyHandler — /health/ready: 200, когда gRPC SERVING и база отвечает на Ping в срок timeout; иначе 503.
func readyHandler(serving func() bool, ping func(context.Context) error, timeout time.Duration) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !serving() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		if err := ping(ctx); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

// closer — ресурс с именем для журнала и функцией закрытия.
type closer struct {
	name string
	fn   func(context.Context) error
}

// stopper — шаги остановки по порядку: NOT_SERVING → GracefulStop → таймеры → HTTP → ресурсы.
type stopper struct {
	logger        *slog.Logger
	setNotServing func()
	grpcStop      func(timeout time.Duration)
	stopLoops     func()
	httpStop      func(ctx context.Context) error
	closers       []closer
}

// shutdownSequence выполняет остановку; срок ROUTER_SHUTDOWN_TIMEOUT действует на gRPC, HTTP и закрытие ресурсов.
func shutdownSequence(s stopper, timeout time.Duration) {
	logger := s.logger
	if logger == nil {
		logger = slog.Default()
	}
	s.setNotServing()
	s.grpcStop(timeout)
	s.stopLoops()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := s.httpStop(ctx); err != nil {
		logger.Warn("служебный HTTP остановлен с ошибкой", "reason", err.Error())
	}
	closeAll(s.closers, logger)
}

// closeAll закрывает ресурсы в порядке списка (список — порядок закрытия); ошибки — в журнал.
func closeAll(closers []closer, logger *slog.Logger) {
	for _, c := range closers {
		if err := c.fn(context.Background()); err != nil {
			logger.Warn("ресурс закрыт с ошибкой", "resource", c.name, "reason", err.Error())
		}
	}
}

// reversed — ресурсы в обратном порядке открытия (порядок закрытия).
func reversed(closers []closer) []closer {
	out := make([]closer, 0, len(closers))
	for i := len(closers) - 1; i >= 0; i-- {
		out = append(out, closers[i])
	}
	return out
}

// every вызывает tick каждые interval до отмены ctx; у каждого прохода срок timeout (Constitution IV: у каждого
// исходящего вызова есть тайм-аут); ошибка прохода — в журнал, таймер продолжает работу.
func every(ctx context.Context, wg *sync.WaitGroup, interval, timeout time.Duration, name string, logger *slog.Logger, tick func(context.Context) error) {
	defer wg.Done()
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			tickCtx, cancel := context.WithTimeout(ctx, timeout)
			err := tick(tickCtx)
			cancel()
			if err != nil && ctx.Err() == nil {
				logger.WarnContext(ctx, "проход завершился с ошибкой", "loop", name, "reason", err.Error())
			}
		}
	}
}
