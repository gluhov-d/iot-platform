// Package service — сценарии домена router-manager: опрос, создание, ответ, проход зависших, публикация событий.
package service

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/port"
)

// Options — параметры, которые приходят из конфигурации; сами значения домен не задаёт.
type Options struct {
	// NegCacheEnabled — ROUTER_NEG_CACHE_ENABLED: false — кэш не читается и не пишется.
	NegCacheEnabled bool
	// NegCacheTTL — срок записи «нет команды» (ROUTER_NEG_CACHE_TTL).
	NegCacheTTL time.Duration
	// GenTTL — срок поколения роутера (ROUTER_GEN_TTL).
	GenTTL time.Duration
}

// CommandService — опрос роутерами, создание команд администратором, ответы роутеров и чтение.
type CommandService struct {
	store   port.CommandStore
	cache   port.NegCache
	metrics port.Metrics
	clock   port.Clock
	ids     port.IDGenerator
	logger  *slog.Logger
	opts    Options
	watch   *WatchDeps // nil — потоковая выдача не включена (WithWatch)
}

// NewCommandService собирает сервис из портов. cache может быть nil, если NegCacheEnabled = false.
func NewCommandService(
	store port.CommandStore,
	cache port.NegCache,
	metrics port.Metrics,
	clock port.Clock,
	ids port.IDGenerator,
	logger *slog.Logger,
	opts Options,
) *CommandService {
	return &CommandService{store: store, cache: cache, metrics: metrics, clock: clock, ids: ids, logger: logger, opts: opts}
}

// PollResult — ответ на опрос: команда (nil — команды нет) и признак «опросить сразу».
type PollResult struct {
	Command     *model.Command
	MorePending bool
}

// Poll выдаёт роутеру самую старую команду NEW. Запись «нет команды» в кэше — без обращения к хранилищу.
// Поколение читается до запроса в хранилище: запись «нет команды» ставится, только если поколение не изменилось.
func (s *CommandService) Poll(ctx context.Context, routerID string) (PollResult, error) {
	gen, genKnown := "", false
	if s.opts.NegCacheEnabled {
		empty, err := s.cache.HasEmpty(ctx, routerID)
		switch {
		case err != nil:
			s.cacheError(ctx, port.CacheOpGet, err)
		case empty:
			s.metrics.Poll(port.SourceCache, port.ResultEmpty)
			return PollResult{}, nil
		}
		g, err := s.cache.Generation(ctx, routerID)
		if err != nil {
			s.cacheError(ctx, port.CacheOpGeneration, err)
		} else {
			gen, genKnown = g, true
		}
	}

	cmd, more, err := s.store.IssueNext(ctx, routerID)
	if err != nil {
		return PollResult{}, s.storageError(ctx, "выдача", err)
	}
	if cmd == nil {
		s.metrics.Poll(port.SourceDB, port.ResultEmpty)
		if genKnown {
			if _, err := s.cache.MarkEmptyIfGeneration(ctx, routerID, gen, s.opts.NegCacheTTL); err != nil {
				s.cacheError(ctx, port.CacheOpSet, err)
			}
		}
		return PollResult{}, nil
	}

	s.metrics.Poll(port.SourceDB, port.ResultCommand)
	if !cmd.CreatedAt.IsZero() {
		s.metrics.DispatchObserved(s.clock.Now().Sub(cmd.CreatedAt))
	}
	return PollResult{Command: cmd, MorePending: more}, nil
}

// Create сохраняет команду в хранилище, затем сбрасывает поколение роутера в кэше. Повтор с тем же request_id
// возвращает существующую команду с её текущим статусом и created = false.
func (s *CommandService) Create(ctx context.Context, in model.NewCommand) (model.Command, bool, error) {
	if err := in.Validate(); err != nil {
		return model.Command{}, false, err
	}
	id, err := s.ids.NewID()
	if err != nil {
		return model.Command{}, false, err
	}

	saved, created, err := s.store.Create(ctx, in.Pending(id))
	if err != nil {
		s.logger.ErrorContext(ctx, "запись команды", slog.String("error", err.Error()))
		if errors.Is(err, port.ErrNotApplied) {
			return model.Command{}, false, model.ErrCommandNotCreated
		}
		return model.Command{}, false, model.ErrResultUnknown
	}

	// Сброс после фиксации и на повторе: если первый сброс не удался, повтор его восстанавливает.
	if s.opts.NegCacheEnabled {
		if err := s.cache.BumpGeneration(ctx, in.RouterID, s.opts.GenTTL); err != nil {
			s.cacheError(ctx, port.CacheOpBump, err)
		}
	}
	// Сигнал потокам WatchCommands — после фиксации и сброса поколения, тоже и на повторе. Ошибка ответ не меняет:
	// команда в базе, поток проверит её по резервному таймеру (ADR-0028).
	if s.watch != nil && s.watch.Notifier != nil {
		if err := s.watch.Notifier.Notify(ctx, in.RouterID); err != nil {
			s.cacheError(ctx, port.CacheOpWake, err)
		}
	}
	if created {
		s.metrics.CommandCreated(in.Type)
	}
	return saved, created, nil
}

// Get возвращает команду по идентификатору. Нет такой — model.ErrNotFound.
func (s *CommandService) Get(ctx context.Context, commandID string) (model.Command, error) {
	if err := model.ValidateCommandID(commandID); err != nil {
		return model.Command{}, err
	}
	cmd, err := s.store.Get(ctx, commandID)
	if err != nil {
		if errors.Is(err, model.ErrNotFound) {
			return model.Command{}, model.ErrNotFound
		}
		return model.Command{}, s.storageError(ctx, "чтение", err)
	}
	return cmd, nil
}

// FindByRequestID сверяет результат создания по ключу идемпотентности.
func (s *CommandService) FindByRequestID(ctx context.Context, routerID, requestID string) (model.Command, error) {
	if err := model.ValidateRouterID(routerID); err != nil {
		return model.Command{}, err
	}
	if err := model.ValidateRequestID(requestID); err != nil {
		return model.Command{}, err
	}
	cmd, err := s.store.FindByRequestID(ctx, routerID, requestID)
	if err != nil {
		if errors.Is(err, model.ErrNotFound) {
			return model.Command{}, model.ErrNotFound
		}
		return model.Command{}, s.storageError(ctx, "сверка создания", err)
	}
	return cmd, nil
}

// Report применяет итог роутера. applied = true — итог записан; false — итог уже был (повтор или поздний ответ).
// Команда в NEW — model.ErrCommandNotIssued; чужая или несуществующая — model.ErrNotFound.
func (s *CommandService) Report(ctx context.Context, routerID, commandID string, out model.Outcome, msg string) (model.Command, bool, error) {
	if err := model.ValidateCommandID(commandID); err != nil {
		return model.Command{}, false, err
	}
	if !out.Valid() {
		return model.Command{}, false, &model.InvalidFieldError{Field: "outcome", Rule: "UNSPECIFIED недопустим: SUCCESS или FAILED"}
	}
	if err := model.ValidateMessage(msg); err != nil {
		return model.Command{}, false, err
	}

	now := s.clock.Now()
	// Условие записи — статус SENT: переход из SENT известен заранее, поэтому текущую запись хранилище
	// читает только при отказе записи.
	sent := model.Command{ID: commandID, RouterID: routerID, Status: model.StatusSent}
	next, _, err := sent.Report(out, msg, now)
	if err != nil {
		return model.Command{}, false, err
	}

	applied, cur, err := s.store.Report(ctx, routerID, commandID, next)
	if err != nil {
		if errors.Is(err, model.ErrNotFound) {
			return model.Command{}, false, model.ErrNotFound
		}
		return model.Command{}, false, s.storageError(ctx, "запись ответа", err)
	}
	if applied {
		if !cur.SentAt.IsZero() {
			s.metrics.CompletionObserved(out, now.Sub(cur.SentAt))
		}
		return cur, true, nil
	}

	if cur.RouterID != routerID {
		return model.Command{}, false, model.ErrNotFound // чужую команду не раскрываем
	}
	// Итог не записан: NEW — ErrCommandNotIssued; итоговый статус — повтор или поздний ответ (таблица переходов).
	if _, _, err := cur.Report(out, msg, now); err != nil {
		return model.Command{}, false, err
	}
	s.countLate(cur)
	return cur, false, nil
}

// countLate считает поздний ответ: команда уже FAILED по TIMEOUT.
func (s *CommandService) countLate(cmd model.Command) {
	if cmd.Status == model.StatusFailed && cmd.FailureReason == model.FailureTimeout {
		s.metrics.LateReport()
	}
}

// cacheError учитывает ошибку кэша и пишет её в лог; ответ при этом штатный.
func (s *CommandService) cacheError(ctx context.Context, op string, err error) {
	s.metrics.CacheError(op)
	s.logger.WarnContext(ctx, "ошибка кэша", slog.String("op", op), slog.String("error", err.Error()))
}

// storageError переводит ошибку хранилища: срок контекста проходит как есть (адаптер вернёт DEADLINE_EXCEEDED),
// остальное — ErrStorageUnavailable; причина — в лог.
func (s *CommandService) storageError(ctx context.Context, op string, err error) error {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return err
	}
	s.logger.ErrorContext(ctx, "хранилище недоступно", slog.String("op", op), slog.String("error", err.Error()))
	return model.ErrStorageUnavailable
}
