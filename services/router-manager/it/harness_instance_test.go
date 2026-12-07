//go:build integration

package it

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/gluhov-d/iot-platform/services/router-manager/emulator"
	rgrpc "github.com/gluhov-d/iot-platform/services/router-manager/internal/adapter/in/grpc"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/adapter/in/grpc/auth"
	pgad "github.com/gluhov-d/iot-platform/services/router-manager/internal/adapter/out/postgres"
	redisad "github.com/gluhov-d/iot-platform/services/router-manager/internal/adapter/out/redis"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/config"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/port"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/service"
	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/observability"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

// instanceOpts — отступления теста от базовой конфигурации и точки подключения обёрток.
type instanceOpts struct {
	// env — переопределения переменных окружения (сроки, доли, флаги).
	env map[string]string
	// storeWrap оборачивает хранилище команд (задержка или ошибка после фиксации — T028, R24).
	storeWrap func(port.CommandStore) port.CommandStore
	// eventWrap оборачивает журнал событий (остановка до записи или после записи до подтверждения — T029).
	eventWrap func(port.EventLog) port.EventLog
	// redisCut — обрыв Redis только у этого экземпляра (T061); nil — Redis исправен.
	redisCut *redisCut
}

// instance — один экземпляр router-manager в процессе теста: та же сборка, что в cmd/router-manager/main.go.
type instance struct {
	addr     string
	srv      *rgrpc.Server
	logs     *lockedBuffer
	metrics  *observability.Metrics
	sql      *queryCounter
	pool     *pgxpool.Pool
	rdb      *goredis.Client
	loops    sync.WaitGroup
	stopOnce sync.Once
	stopLoop context.CancelFunc
	timeout  time.Duration
}

// Addr — адрес gRPC экземпляра (host:port, 127.0.0.1 на свободном порту).
func (i *instance) Addr() string { return i.addr }

// Logs — строки журнала экземпляра (JSON, по одной на строку).
func (i *instance) Logs() []string { return i.logs.Lines() }

// SQLCount — число SQL-выражений, посланных пулом экземпляра с последнего сброса.
func (i *instance) SQLCount() int64 { return i.sql.n.Load() }

// ResetSQL обнуляет счётчик SQL (FR-026).
func (i *instance) ResetSQL() { i.sql.n.Store(0) }

// Stop — штатная остановка: NOT_SERVING, дожидаются текущие вызовы (ROUTER_SHUTDOWN_TIMEOUT), таймеры, ресурсы.
func (i *instance) Stop() {
	i.stopOnce.Do(func() {
		i.srv.Shutdown(i.timeout)
		i.stopLoop()
		i.loops.Wait()
		_ = i.rdb.Close()
		i.pool.Close()
	})
}

// Kill — жёсткая остановка: вызовы обрываются сразу, таймеры и ресурсы останавливаются как при Stop.
func (i *instance) Kill() {
	i.stopOnce.Do(func() {
		i.srv.Shutdown(time.Nanosecond)
		i.stopLoop()
		i.loops.Wait()
		_ = i.rdb.Close()
		i.pool.Close()
	})
}

// baseEnv — переменные окружения экземпляра: значения стенда (.env.example), адреса — из контейнеров теста.
func (s *stack) baseEnv() map[string]string {
	return map[string]string{
		"ROUTER_MANAGER_GRPC_PORT":      "9090",
		"ROUTER_MANAGER_METRICS_PORT":   "8081",
		"ROUTER_GRPC_REFLECTION":        "false",
		"ROUTER_MAX_CONCURRENT_STREAMS": "1000",
		"ROUTER_SHUTDOWN_TIMEOUT":       "10s",
		"ROUTER_REQUEST_TIMEOUT":        "2s",
		"ROUTER_COMMAND_SENT_TIMEOUT":   "60s",

		"ROUTER_MANAGER_DB_URL":      "postgres://" + s.pgHostPort + "/" + dbName + "?sslmode=disable",
		"ROUTER_MANAGER_DB_USER":     dbUser,
		"ROUTER_MANAGER_DB_PASSWORD": s.dbPass,
		"ROUTER_DB_MAX_CONNS":        "16",
		"ROUTER_DB_CONNECT_TIMEOUT":  "5s",

		"REDIS_SENTINEL_NODES":  s.sentinelAddr,
		"REDIS_SENTINEL_MASTER": redisMaster,
		"REDIS_PASSWORD":        s.redisPass,
		"ROUTER_REDIS_TIMEOUT":  "100ms",

		"ROUTER_NEG_CACHE_ENABLED":        "true",
		"ROUTER_PPROF_ENABLED":            "false",
		"ROUTER_WATCH_FALLBACK_INTERVAL":  "5s",
		"ROUTER_WATCH_MAX_DURATION":       "10m",
		"ROUTER_WATCH_MAX_STREAMS":        "10000",
		"ROUTER_WATCH_SEND_TIMEOUT":       "5s",
		"ROUTER_GRPC_KEEPALIVE_TIME":      "30s",
		"ROUTER_GRPC_KEEPALIVE_TIMEOUT":   "10s",
		"ROUTER_NEG_CACHE_TTL":            "15s",
		"ROUTER_GEN_TTL":                  "1h",
		"ROUTER_STUCK_SCAN_INTERVAL":      "10s",
		"ROUTER_STUCK_SCAN_BATCH":         "100",
		"ROUTER_EVENT_PUBLISH_INTERVAL":   "2s",
		"ROUTER_EVENT_PUBLISH_BATCH":      "100",
		"ROUTER_STATUS_SNAPSHOT_INTERVAL": "15s",

		"ROUTER_AUTH_KEYS":           s.keyID + ":" + b64Key(s.key),
		"ROUTER_AUTH_CURRENT_KEY_ID": s.keyID,
		"ROUTER_AUTH_MAX_SKEW":       "60s",
		"ROUTER_AUTH_REPLAY_TTL":     "120s",
		"ROUTER_AUTH_MODE_POLL":      "200ms",

		"KEYCLOAK_ISSUER_URI":           s.kcBase + "/realms/" + realmName,
		"KEYCLOAK_JWK_SET_URI":          s.kcBase + "/realms/" + realmName + "/protocol/openid-connect/certs",
		"KEYCLOAK_JWK_REFRESH_INTERVAL": "1h",
		"KEYCLOAK_JWK_READ_TIMEOUT":     "2s",
		"JWT_CLOCK_SKEW":                "30s",
		"ROUTER_MANAGER_AUDIENCE":       "router-manager",

		"OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:4319",
		"OTEL_SERVICE_NAME":           "router-manager",
		"LOG_LEVEL":                   "INFO",
	}
}

// dialer переводит адрес мастера из Sentinel (имя в сети контейнеров) на проброшенный порт хоста.
func (s *stack) dialer() func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr == redisMasterAlias+":6379" {
			addr = s.redisMasterAddr
		}
		var d net.Dialer
		return d.DialContext(ctx, network, addr)
	}
}

// keyring — ключи подписи роутеров, общие для экземпляров и эмулятора (ADR-0023).
func (s *stack) keyring() routerauth.Keyring {
	kr, err := routerauth.NewKeyring(map[string][]byte{s.keyID: s.key}, s.keyID, 60*time.Second)
	if err != nil {
		panic(err)
	}
	return kr
}

// startInstance собирает экземпляр из internal-пакетов так же, как main.go, и слушает на свободном порту.
// Остановка — t.Cleanup (штатная); тест может остановить его раньше: Stop и Kill — идемпотентны.
func startInstance(t *testing.T, o instanceOpts) *instance {
	t.Helper()
	ctx := context.Background()

	env := stk.baseEnv()
	for k, v := range o.env {
		env[k] = v
	}
	cfg, err := config.Load(func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	})
	if err != nil {
		t.Fatalf("конфигурация: %v", err)
	}

	logs := &lockedBuffer{}
	logger := observability.NewLogger(logs, cfg.Observability.LogLevel)

	// Пул — как pgad.NewPool, плюс счётчик SQL (T031); трассировка otelpgx сохраняется.
	pc, err := pgxpool.ParseConfig(cfg.DB.URL)
	if err != nil {
		t.Fatalf("адрес базы: %v", err)
	}
	counter := &queryCounter{}
	pc.ConnConfig.User = cfg.DB.User
	pc.ConnConfig.Password = cfg.DB.Password
	pc.ConnConfig.ConnectTimeout = cfg.DB.ConnectTimeout
	pc.ConnConfig.Tracer = chainTracer{otelpgx.NewTracer(), counter}
	pc.MaxConns = int32(cfg.DB.MaxConns)
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		t.Fatalf("пул базы: %v", err)
	}

	dial := stk.dialer()
	if o.redisCut != nil {
		dial = stk.dialerCut(o.redisCut)
	}
	rdb, err := redisad.NewFailoverClient(cfg.Redis, dial)
	if err != nil {
		pool.Close()
		t.Fatalf("redis: %v", err)
	}

	kr, err := routerauth.NewKeyring(cfg.Auth.Keys, cfg.Auth.CurrentKeyID, cfg.Auth.MaxSkew)
	if err != nil {
		t.Fatalf("ключи: %v", err)
	}
	verifier, err := auth.NewVerifier(ctx, auth.Config{
		Issuer:              cfg.Keycloak.IssuerURI,
		JWKSURL:             cfg.Keycloak.JWKSURI,
		Audience:            cfg.Keycloak.Audience,
		ClockSkew:           cfg.Keycloak.ClockSkew,
		JWKSReadTimeout:     cfg.Keycloak.JWKReadTimeout,
		JWKSRefreshInterval: cfg.Keycloak.JWKRefreshInterval,
	}, logger)
	if err != nil {
		t.Fatalf("ключи проверки токенов: %v", err)
	}

	clock := itClock{}
	metrics := observability.NewMetrics()
	repo := pgad.NewRepository(pool)
	events := pgad.NewEventStore(pool)
	cache := redisad.NewCache(rdb)
	var store port.CommandStore = repo
	if o.storeWrap != nil {
		store = o.storeWrap(repo)
	}
	var eventLog port.EventLog = service.SlogEventLog{Handler: observability.NewEventHandler(logs)}
	if o.eventWrap != nil {
		eventLog = o.eventWrap(eventLog)
	}

	cmds := service.NewCommandService(store, cache, metrics, clock, uuidIDs{}, logger, service.Options{
		NegCacheEnabled: cfg.NegCache.Enabled,
		NegCacheTTL:     cfg.NegCache.TTL,
		GenTTL:          cfg.NegCache.GenTTL,
	})
	// Потоковая выдача — как в main.go: одна подписка Redis на экземпляр, сигнал из Create.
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
	// Как в main.go: отметка читается до приёма вызовов, затем фоном раз в ModePoll.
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

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("порт: %v", err)
	}

	inst := &instance{
		addr:    lis.Addr().String(),
		srv:     srv,
		logs:    logs,
		metrics: metrics,
		sql:     counter,
		pool:    pool,
		rdb:     rdb,
		timeout: cfg.ShutdownTimeout,
	}
	// Таймеры — как в main.go: проходы зависших, публикация событий, снимок статусов.
	loopCtx, stopLoop := context.WithCancel(context.Background())
	inst.stopLoop = stopLoop
	stuck := service.NewStuckScanner(repo, metrics, logger, cfg.CommandSentTimeout, cfg.Stuck.ScanBatch)
	publisher := service.NewEventPublisher(events, eventLog, logger, cfg.Events.PublishBatch)
	snapshot := service.NewSnapshot(repo, events, metrics, logger)
	inst.loops.Add(5)
	go func() {
		defer inst.loops.Done()
		wake.Run(loopCtx)
	}()
	go every(loopCtx, &inst.loops, cfg.Stuck.ScanInterval, cfg.RequestTimeout, "зависшие", logger, func(c context.Context) error {
		_, err := stuck.Tick(c)
		return err
	})
	go every(loopCtx, &inst.loops, cfg.Events.PublishInterval, cfg.RequestTimeout, "события", logger, func(c context.Context) error {
		_, err := publisher.Tick(c)
		return err
	})
	go every(loopCtx, &inst.loops, cfg.Observability.StatusSnapshotInterval, cfg.RequestTimeout, "снимок", logger, snapshot.Tick)
	go every(loopCtx, &inst.loops, cfg.Auth.ModePoll, cfg.RequestTimeout, "режим", logger, func(c context.Context) error {
		guard.RefreshMode(c)
		return nil
	})

	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(inst.Stop)
	return inst
}

// every вызывает tick каждые interval до отмены ctx; у каждого прохода срок timeout (как в main.go).
func every(ctx context.Context, wg *sync.WaitGroup, interval, timeout time.Duration, name string, logger *slog.Logger, tick func(context.Context) error) {
	defer wg.Done()
	tk := time.NewTicker(interval)
	defer tk.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tk.C:
			tickCtx, cancel := context.WithTimeout(ctx, timeout)
			err := tick(tickCtx)
			cancel()
			if err != nil && ctx.Err() == nil {
				logger.WarnContext(ctx, "проход завершился с ошибкой", "loop", name, "reason", err.Error())
			}
		}
	}
}

// startFleet запускает флот эмулятора против адреса экземпляра; остановка — t.Cleanup.
func startFleet(t *testing.T, addr string, set emulator.Settings) {
	t.Helper()
	conn, err := grpc.NewClient("dns:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("клиент эмулятора: %v", err)
	}
	fleet, err := emulator.NewFleet(routerv1.NewRouterAgentServiceClient(conn), stk.keyring(), set, nil, nil)
	if err != nil {
		_ = conn.Close()
		t.Fatalf("флот: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = fleet.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
		_ = conn.Close()
	})
}

// dialAdmin — клиент RouterAdminService к экземпляру; соединение закрывает t.Cleanup.
func dialAdmin(t *testing.T, addr string) routerv1.RouterAdminServiceClient {
	t.Helper()
	conn, err := grpc.NewClient("dns:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("клиент администратора: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return routerv1.NewRouterAdminServiceClient(conn)
}

// withToken добавляет сервисный токен в метаданные вызова (Authorization: Bearer).
func withToken(ctx context.Context, tok string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+tok)
}

// resetReplayMode убирает общую отметку режима PostgreSQL, оставшуюся от прошлых тестов: база одна на весь пакет,
// а отметка держится ROUTER_AUTH_REPLAY_TTL + 2 × ROUTER_AUTH_MODE_POLL после ошибки Redis. Тест, которому нужен
// выключенный режим, вызывает её в начале (в середине теста отметку не трогаем — её видят все экземпляры).
func resetReplayMode(t *testing.T) {
	t.Helper()
	if _, err := stk.pgSuper.Exec(context.Background(), "DELETE FROM router_auth_replay_mode"); err != nil {
		t.Fatalf("сброс отметки режима: %v", err)
	}
}

// quietLoops добавляет к окружению экземпляра отодвинутые на час фоновые проходы (поиск зависших команд, публикация
// событий, снимок статусов). Тест, который считает SQL-выражения опроса (SQLCount), задаёт их: проход публикации
// событий каждые 2 с даёт BEGIN, SELECT и COMMIT, и счётчик, попавший в такт, расходится с ожидаемым нулём.
func quietLoops(extra map[string]string) map[string]string {
	m := map[string]string{
		"ROUTER_STUCK_SCAN_INTERVAL":      "1h",
		"ROUTER_EVENT_PUBLISH_INTERVAL":   "1h",
		"ROUTER_STATUS_SNAPSHOT_INTERVAL": "1h",
	}
	for k, v := range extra {
		m[k] = v
	}
	return m
}

// dbCount — число строк по запросу под суперпользователем (проверка состояния базы, не через сервис).
func dbCount(t *testing.T, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := stk.pgSuper.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("счёт строк %q: %v", query, err)
	}
	return n
}

// lockedBuffer — приём строк журнала в памяти (потокобезопасно).
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// Lines — строки журнала без пустых.
func (b *lockedBuffer) Lines() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []string
	for _, line := range strings.Split(b.buf.String(), "\n") {
		if line != "" {
			out = append(out, line)
		}
	}
	return out
}

var _ io.Writer = (*lockedBuffer)(nil)

// itClock — часы экземпляра теста (системные).
type itClock struct{}

func (itClock) Now() time.Time { return time.Now() }

// uuidIDs — идентификаторы команд UUIDv7, как в main.go.
type uuidIDs struct{}

func (uuidIDs) NewID() (string, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", err
	}
	return id.String(), nil
}
