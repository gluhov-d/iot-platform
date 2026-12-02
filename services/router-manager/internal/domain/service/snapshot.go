package service

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/port"
)

// Snapshot — один такт снимка по базе: число команд по статусам и неотправленные события (раз в
// ROUTER_STATUS_SNAPSHOT_INTERVAL). Ошибка оставляет прежние значения метрик.
type Snapshot struct {
	store   port.CommandStore
	events  port.EventStore
	metrics port.Metrics
	logger  *slog.Logger
}

// NewSnapshot собирает снимок из портов.
func NewSnapshot(store port.CommandStore, events port.EventStore, metrics port.Metrics, logger *slog.Logger) *Snapshot {
	return &Snapshot{store: store, events: events, metrics: metrics, logger: logger}
}

// Tick обновляет метрики статусов и числа неотправленных событий.
func (s *Snapshot) Tick(ctx context.Context) error {
	counts, err := s.store.StatusCounts(ctx)
	if err != nil {
		err = fmt.Errorf("снимок статусов: %w", err)
		s.logger.ErrorContext(ctx, "снимок пропущен", slog.String("error", err.Error()))
		return err
	}
	pending, err := s.events.PendingEvents(ctx)
	if err != nil {
		err = fmt.Errorf("неотправленные события: %w", err)
		s.logger.ErrorContext(ctx, "снимок пропущен", slog.String("error", err.Error()))
		return err
	}
	s.metrics.CommandsByStatus(counts)
	s.metrics.EventsPending(pending)
	return nil
}
