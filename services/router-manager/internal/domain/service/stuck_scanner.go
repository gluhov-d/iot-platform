package service

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/port"
)

// StuckScanner — один такт прохода зависших: SENT старше срока → FAILED(TIMEOUT) с событием в outbox,
// затем очистка истёкших подписей. Вызывается каждым экземпляром по таймеру (ROUTER_STUCK_SCAN_INTERVAL).
type StuckScanner struct {
	store       port.StuckStore
	metrics     port.Metrics
	logger      *slog.Logger
	sentTimeout time.Duration
	batch       int
}

// NewStuckScanner — sentTimeout и batch приходят из конфигурации.
func NewStuckScanner(store port.StuckStore, metrics port.Metrics, logger *slog.Logger, sentTimeout time.Duration, batch int) *StuckScanner {
	return &StuckScanner{store: store, metrics: metrics, logger: logger, sentTimeout: sentTimeout, batch: batch}
}

// Tick выполняет один такт и возвращает число переведённых команд. Ошибка хранилища пропускает такт:
// она пишется в лог, очистка в этом такте не идёт.
func (s *StuckScanner) Tick(ctx context.Context) (int, error) {
	cmds, err := s.store.FailStuck(ctx, s.sentTimeout, s.batch)
	if err != nil {
		err = fmt.Errorf("проход зависших: %w", err)
		s.logger.ErrorContext(ctx, "проход зависших пропущен", slog.String("error", err.Error()))
		return 0, err
	}
	for _, c := range cmds {
		s.metrics.CommandStuck(c.Type)
	}
	if _, err := s.store.PurgeExpiredReplays(ctx, s.batch); err != nil {
		err = fmt.Errorf("очистка подписей: %w", err)
		s.logger.ErrorContext(ctx, "очистка подписей пропущена", slog.String("error", err.Error()))
		return len(cmds), err
	}
	return len(cmds), nil
}
