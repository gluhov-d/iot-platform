package port

import (
	"context"
	"time"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
)

// Clock — часы экземпляра для метрик и выдачи. Сроки в SQL считает PostgreSQL (now()).
type Clock interface {
	Now() time.Time
}

// IDGenerator — идентификатор команды (UUIDv7, упорядочен по времени).
type IDGenerator interface {
	NewID() (string, error)
}

// EventLog — строка лога зависшей команды (источник оповещения Grafana/Loki, ADR-0025).
// Ошибка записи означает: событие не подтверждается и уйдёт в следующем такте.
type EventLog interface {
	WriteStuck(ctx context.Context, ev model.Event) error
}
