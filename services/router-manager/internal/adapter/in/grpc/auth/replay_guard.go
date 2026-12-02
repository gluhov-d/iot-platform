package auth

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Имена хранилищ и результатов для router_manager_replay_checks_total{store,result}.
const (
	StoreRedis    = "redis"
	StorePostgres = "postgres"

	// Результаты проверки (FR-022): accepted — подпись принята впервые, replay — повтор, error — ошибка хранилища.
	ResultAccepted = "accepted"
	ResultReplay   = "replay"
	ResultError    = "error"
)

// ReplayStore — одноразовость подписи в одном хранилище: записать, если нет или срок истёк.
// true — подпись записана впервые, false — повтор. Redis: SET NX PX; PostgreSQL: router_auth_replay.
type ReplayStore interface {
	Remember(ctx context.Context, routerID, sig string, ttl time.Duration) (bool, error)
}

// Clock — источник времени; тесты двигают его сами.
type Clock interface {
	Now() time.Time
}

// ReplayMetrics — счётчик проверок одноразовости; реализацию даёт слой наблюдаемости.
type ReplayMetrics interface {
	ReplayCheck(store, result string)
}

// ReplayConfig — срок записи принятой подписи (ROUTER_AUTH_REPLAY_TTL); он же длина режима PostgreSQL.
type ReplayConfig struct {
	TTL time.Duration
}

// ReplayGuard проверяет одноразовость подписи после её верификации (неверная подпись не доходит до хранилищ).
//
// Обычный режим: Redis. Ошибка Redis — ReplayGuard переходит в режим PostgreSQL на TTL после последней ошибки;
// в нём подпись проверяется в обоих хранилищах (Redis — если отвечает): повтор, известный любому, — отказ.
// Недоступны оба — UNAVAILABLE.
type ReplayGuard struct {
	ttl      time.Duration
	redis    ReplayStore
	postgres ReplayStore
	clock    Clock
	metrics  ReplayMetrics
	logger   *slog.Logger

	mu           sync.Mutex
	hasRedisErr  bool
	lastRedisErr time.Time
}

// NewReplayGuard создаёт проверку одноразовости над двумя хранилищами.
func NewReplayGuard(cfg ReplayConfig, redis, postgres ReplayStore, clock Clock, metrics ReplayMetrics, logger *slog.Logger) *ReplayGuard {
	if logger == nil {
		logger = slog.Default()
	}
	return &ReplayGuard{
		ttl:      cfg.TTL,
		redis:    redis,
		postgres: postgres,
		clock:    clock,
		metrics:  metrics,
		logger:   logger,
	}
}

// Check возвращает nil для подписи, принятой впервые; иначе status-ошибку: UNAUTHENTICATED (повтор)
// или UNAVAILABLE (оба хранилища недоступны).
func (g *ReplayGuard) Check(ctx context.Context, routerID, sig string) error {
	now := g.clock.Now()
	pgMode := g.inPostgresMode(now)

	redisFirst, redisErr := g.redis.Remember(ctx, routerID, sig, g.ttl)
	g.metrics.ReplayCheck(StoreRedis, outcome(redisFirst, redisErr))
	if redisErr != nil {
		g.logger.WarnContext(ctx, "Redis недоступен при проверке повтора подписи", "reason", redisErr.Error())
		g.markRedisError(now)
		pgMode = true
	}
	if redisErr == nil && !redisFirst {
		return replayRejected()
	}
	if !pgMode {
		return nil
	}

	pgFirst, pgErr := g.postgres.Remember(ctx, routerID, sig, g.ttl)
	g.metrics.ReplayCheck(StorePostgres, outcome(pgFirst, pgErr))
	if pgErr != nil && redisErr != nil {
		g.logger.ErrorContext(ctx, "оба хранилища одноразовости недоступны", "reason", pgErr.Error())
		return status.Error(codes.Unavailable, "storage unavailable")
	}
	if pgErr == nil && !pgFirst {
		return replayRejected()
	}
	if pgErr != nil {
		// PostgreSQL недоступен, Redis ответил «впервые»: подпись записана в Redis, повтор отловит он.
		g.logger.WarnContext(ctx, "PostgreSQL недоступен при проверке повтора подписи", "reason", pgErr.Error())
	}
	return nil
}

func (g *ReplayGuard) markRedisError(now time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.hasRedisErr = true
	g.lastRedisErr = now
}

// inPostgresMode — прошло меньше TTL с последней ошибки Redis.
func (g *ReplayGuard) inPostgresMode(now time.Time) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.hasRedisErr && now.Before(g.lastRedisErr.Add(g.ttl))
}

func outcome(first bool, err error) string {
	switch {
	case err != nil:
		return ResultError
	case first:
		return ResultAccepted
	default:
		return ResultReplay
	}
}

func replayRejected() error {
	return status.Error(codes.Unauthenticated, "unauthenticated")
}
