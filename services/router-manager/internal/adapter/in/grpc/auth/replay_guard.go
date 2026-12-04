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

// ModeStore — общая для экземпляров отметка режима PostgreSQL (router_auth_replay_mode, data-model.md, R27).
type ModeStore interface {
	// Activate продлевает отметку: pg_until = GREATEST(pg_until, now() + ttl) по часам PostgreSQL.
	Activate(ctx context.Context, ttl time.Duration) error
	// Active — режим включён сейчас и его остаток; нет строки — (false, 0, nil).
	Active(ctx context.Context) (active bool, remaining time.Duration, err error)
}

// ReplayConfig — срок записи принятой подписи (ROUTER_AUTH_REPLAY_TTL) и интервал чтения отметки режима
// (ROUTER_AUTH_MODE_POLL).
type ReplayConfig struct {
	TTL      time.Duration
	ModePoll time.Duration
}

// ReplayGuard проверяет одноразовость подписи после её верификации (неверная подпись не доходит до хранилищ).
//
// Обычный режим: Redis. Ошибка Redis — экземпляр ставит общую отметку режима PostgreSQL и пишет подпись в резерв
// PostgreSQL; в режиме подпись проверяется в обоих хранилищах (Redis — если отвечает): повтор, известный любому, — отказ.
// Режим известен по отметке, а не по памяти экземпляра: экземпляр читает её фоном раз в ModePoll. До первого чтения
// и при трёх подряд неудачных чтениях режим считается включённым. Недоступны оба — UNAVAILABLE.
type ReplayGuard struct {
	ttl      time.Duration
	modePoll time.Duration
	redis    ReplayStore
	postgres ReplayStore
	modes    ModeStore
	clock    Clock
	metrics  ReplayMetrics
	logger   *slog.Logger
	// sleep — пауза до видимости отметки; в тестах подменяется (неэкспортируемый сеттер).
	sleep func(ctx context.Context, d time.Duration) error

	// actMu сериализует решения о записи отметки: параллельные вызовы не пишут её дважды и ждут общей паузы.
	actMu sync.Mutex
	// mu защищает состояние чтения и записи отметки.
	mu        sync.Mutex
	known     bool      // было хотя бы одно успешное чтение отметки
	lastRead  time.Time // локальные часы на момент последнего успешного чтения
	modeUntil time.Time // локальные часы: до этого момента режим включён по последним данным
	lastWrite time.Time // локальные часы последней записи отметки этим экземпляром
	ownUntil  time.Time // локальные часы: до этого момента действует отметка, записанная этим экземпляром (пауза после неё уже отслужена)
	readyAt   time.Time // локальные часы: отметку видят все экземпляры; резерв раньше не пишем
}

// sleepCtx — пауза по часам процесса; отмена контекста прерывает её.
func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// NewReplayGuard создаёт проверку одноразовости над двумя хранилищами и общей отметкой режима.
func NewReplayGuard(cfg ReplayConfig, redis, postgres ReplayStore, modes ModeStore, clock Clock, metrics ReplayMetrics, logger *slog.Logger) *ReplayGuard {
	if logger == nil {
		logger = slog.Default()
	}
	return &ReplayGuard{
		ttl:      cfg.TTL,
		modePoll: cfg.ModePoll,
		redis:    redis,
		postgres: postgres,
		modes:    modes,
		clock:    clock,
		metrics:  metrics,
		logger:   logger,
		sleep:    sleepCtx,
	}
}

// RefreshMode читает отметку режима один раз (фоном раз в ModePoll и при старте). Ошибка чтения — журнал WARN:
// состояние режима не меняется, пока чтения не удаются подряд три интервала.
func (g *ReplayGuard) RefreshMode(ctx context.Context) {
	_, remaining, err := g.modes.Active(ctx)
	if err != nil {
		g.logger.WarnContext(ctx, "не удалось прочитать отметку режима PostgreSQL", "reason", err.Error())
		return
	}
	now := g.clock.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	g.known = true
	g.lastRead = now
	if until := now.Add(remaining); until.After(g.modeUntil) {
		g.modeUntil = until
	}
}

// Check возвращает nil для подписи, принятой впервые; иначе status-ошибку: UNAUTHENTICATED (повтор)
// или UNAVAILABLE (оба хранилища недоступны).
func (g *ReplayGuard) Check(ctx context.Context, routerID, sig string) error {
	pgMode := g.inPostgresMode(g.clock.Now())

	redisFirst, redisErr := g.redis.Remember(ctx, routerID, sig, g.ttl)
	g.metrics.ReplayCheck(StoreRedis, outcome(redisFirst, redisErr))
	if redisErr != nil {
		g.logger.WarnContext(ctx, "Redis недоступен при проверке повтора подписи", "reason", redisErr.Error())
		if err := g.enterPostgresMode(ctx); err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return status.FromContextError(ctxErr).Err()
			}
			g.logger.ErrorContext(ctx, "оба хранилища одноразовости недоступны", "reason", err.Error())
			return status.Error(codes.Unavailable, "storage unavailable")
		}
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
	if pgErr == nil && !pgFirst {
		return replayRejected()
	}
	if pgErr != nil {
		if redisErr != nil {
			g.logger.ErrorContext(ctx, "оба хранилища одноразовости недоступны", "reason", pgErr.Error())
			return status.Error(codes.Unavailable, "storage unavailable")
		}
		// PostgreSQL недоступен, Redis ответил «впервые»: подпись записана в Redis, повтор отловит он.
		g.logger.WarnContext(ctx, "PostgreSQL недоступен при проверке повтора подписи", "reason", pgErr.Error())
	}
	return nil
}

// enterPostgresMode ставит отметку режима (если она локально не свежа) и ждёт, пока её увидят все экземпляры:
// до этого подпись в резерв не пишется. Ошибка — отметка не записана; ошибка контекста — прервано паузой.
func (g *ReplayGuard) enterPostgresMode(ctx context.Context) error {
	if err := g.activate(ctx); err != nil {
		return err
	}
	g.mu.Lock()
	ready := g.readyAt
	g.mu.Unlock()
	if d := ready.Sub(g.clock.Now()); d > 0 {
		return g.sleep(ctx, d)
	}
	return nil
}

// activate записывает отметку режима PostgreSQL с TTL + 2 × ModePoll. Запись пропускается, если режим уже включён
// и его остаток по локальным данным не меньше TTL/2 + 2 × ModePoll; при этом не чаще раза в ModePoll отметка
// продлевается, чтобы режим не истёк при затяжном сбое Redis. Если режим не подтверждён прочитанной отметкой (выключен, не прочитан ни разу или чтение устарело) — после записи
// задаётся readyAt = запись + 1,5 × ModePoll.
func (g *ReplayGuard) activate(ctx context.Context) error {
	g.actMu.Lock()
	defer g.actMu.Unlock()

	now := g.clock.Now()
	g.mu.Lock()
	on := g.inPostgresModeLocked(now)
	// Режим «подтверждён», когда отметку видят остальные экземпляры: она прочитана свежим чтением либо записана нами с отслуженной
	// паузой. Режим «включён по умолчанию» (до первого чтения, три интервала без чтения) этого не гарантирует (FR-018, T081).
	confirmed := now.Before(g.ownUntil) || (g.known && now.Sub(g.lastRead) <= 3*g.modePoll && now.Before(g.modeUntil))
	skip := on && g.modeUntil.Sub(now) >= g.ttl/2+2*g.modePoll && now.Sub(g.lastWrite) < g.modePoll
	g.mu.Unlock()
	if skip {
		return nil
	}

	if err := g.modes.Activate(ctx, g.ttl+2*g.modePoll); err != nil {
		return err
	}
	written := g.clock.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	g.lastWrite = written
	until := written.Add(g.ttl + 2*g.modePoll)
	if until.After(g.modeUntil) {
		g.modeUntil = until
	}
	if !confirmed {
		g.readyAt = written.Add(g.modePoll * 3 / 2)
	}
	g.ownUntil = until
	return nil
}

// inPostgresMode — режим PostgreSQL включён по локальным данным об отметке.
func (g *ReplayGuard) inPostgresMode(now time.Time) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.inPostgresModeLocked(now)
}

// inPostgresModeLocked — до первого чтения и при трёх интервалах без успешного чтения режим включён;
// иначе — пока не истёк остаток, известный по последнему чтению или записи. Вызывать под g.mu.
func (g *ReplayGuard) inPostgresModeLocked(now time.Time) bool {
	return !g.known || now.Sub(g.lastRead) > 3*g.modePoll || now.Before(g.modeUntil)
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
