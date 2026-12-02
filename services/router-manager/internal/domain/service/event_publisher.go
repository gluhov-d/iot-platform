package service

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/port"
)

// EventPublisher — один такт публикации outbox: строка лога на каждое событие пачки, затем подтверждение.
// Остановка или ошибка до подтверждения — события уйдут в следующем такте (доставка «хотя бы один раз»).
type EventPublisher struct {
	store  port.EventStore
	log    port.EventLog
	logger *slog.Logger
	batch  int
}

// NewEventPublisher — batch приходит из конфигурации (ROUTER_EVENT_PUBLISH_BATCH).
func NewEventPublisher(store port.EventStore, log port.EventLog, logger *slog.Logger, batch int) *EventPublisher {
	return &EventPublisher{store: store, log: log, logger: logger, batch: batch}
}

// Tick публикует пачку и возвращает число подтверждённых событий.
func (p *EventPublisher) Tick(ctx context.Context) (int, error) {
	n, err := p.store.PublishPending(ctx, p.batch, func(ctx context.Context, evs []model.Event) error {
		for _, ev := range evs {
			if err := p.log.WriteStuck(ctx, ev); err != nil {
				return fmt.Errorf("строка лога: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		err = fmt.Errorf("публикация событий: %w", err)
		p.logger.ErrorContext(ctx, "публикация событий пропущена", slog.String("error", err.Error()))
		return 0, err
	}
	return n, nil
}

// SlogEventLog пишет строку command_stuck в лог (JSON, traceId добавляет обработчик из контекста).
// Формат — data-model.md, «Строка лога зависшей команды».
type SlogEventLog struct {
	Logger *slog.Logger
}

// WriteStuck пишет одну строку command_stuck.
func (l SlogEventLog) WriteStuck(ctx context.Context, ev model.Event) error {
	l.Logger.LogAttrs(ctx, slog.LevelWarn, "command stuck",
		slog.String("event", "command_stuck"),
		slog.String("event_id", ev.ID),
		slog.String("command_id", ev.CommandID),
		slog.String("router_id", ev.RouterID),
		slog.String("command_type", string(ev.CommandType)),
		slog.Time("sent_at", ev.SentAt),
	)
	return nil
}
