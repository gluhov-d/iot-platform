// Package port — интерфейсы, через которые домен работает с внешним миром. Реализации — в adapter/out.
// Операции повторяют data-model.md; SQL и протокольные детали — у адаптера.
package port

import (
	"context"
	"errors"
	"time"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
)

// ErrNotApplied — запись точно не выполнена (ошибка до отправки данных или отказ PostgreSQL).
// Адаптер оборачивает такую ошибку этим значением; домен переводит её в COMMAND_NOT_CREATED.
// Любая другая ошибка записи — результат неизвестен (RESULT_UNKNOWN).
var ErrNotApplied = errors.New("запись точно не выполнена")

// CommandStore — хранилище команд (router_commands).
type CommandStore interface {
	// Create — «Создание»: вставка или чтение записи с тем же (router_id, request_id).
	// created = true — вставлена новая; false — возвращена существующая с её текущим статусом.
	Create(ctx context.Context, cmd model.Command) (saved model.Command, created bool, err error)
	// IssueNext — «Выдача»: самая старая NEW роутера переводится в SENT. cmd == nil — команды нет.
	// morePending — остались ещё команды в NEW.
	IssueNext(ctx context.Context, routerID string) (cmd *model.Command, morePending bool, err error)
	// Get — «Чтение». Нет записи — model.ErrNotFound.
	Get(ctx context.Context, commandID string) (model.Command, error)
	// FindByRequestID — сверка идемпотентного создания по паре (router_id, request_id).
	// Нет такой пары — model.ErrNotFound.
	FindByRequestID(ctx context.Context, routerID, requestID string) (model.Command, error)
	// Cancel атомарно переводит NEW в CANCELLED. Повтор CANCELLED возвращает запись;
	// любая уже выдававшаяся команда — model.ErrAlreadyIssued, неизвестная — model.ErrNotFound.
	Cancel(ctx context.Context, commandID string) (model.Command, error)
	// Report — «Ответ», условная запись итога: только если команда ещё SENT этого роутера. next несёт новый статус,
	// причину и текст итога (время окончания ставит PostgreSQL). applied = true — cur это запись после записи
	// (с sent_at для метрики); false — cur текущая запись (повтор, поздний ответ, гонка с проходом зависших).
	// Нет команды или она чужая — model.ErrNotFound.
	Report(ctx context.Context, routerID, commandID string, next model.Command) (applied bool, cur model.Command, err error)
	// StatusCounts — «Снимок статусов»: число команд по статусам.
	StatusCounts(ctx context.Context) (map[model.Status]int64, error)
}

// StuckStore — проход зависших и очистка принятых подписей.
type StuckStore interface {
	// FailStuck — «Зависшие»: команды SENT старше sentTimeout переводятся в FAILED(TIMEOUT) пачкой до batch;
	// в той же транзакции пишутся события COMMAND_STUCK (outbox). Возвращает переведённые команды.
	FailStuck(ctx context.Context, sentTimeout time.Duration, batch int) ([]model.StuckCommand, error)
	// PurgeExpiredReplays — очистка истёкших записей router_auth_replay, не больше batch за такт.
	PurgeExpiredReplays(ctx context.Context, batch int) (int64, error)
}

// EventStore — outbox событий (router_command_events).
type EventStore interface {
	// PublishPending — «Публикация событий»: одна транзакция — выбрать неотправленные события пачкой до batch
	// (FOR UPDATE SKIP LOCKED) → вызвать deliver → отметить published_at → COMMIT. Ошибка deliver —
	// откат: события остаются неотправленными. Возвращает число подтверждённых событий.
	PublishPending(ctx context.Context, batch int, deliver func(context.Context, []model.Event) error) (int, error)
	// PendingEvents — число неотправленных событий (метрика router_manager_events_pending).
	PendingEvents(ctx context.Context) (int64, error)
}
