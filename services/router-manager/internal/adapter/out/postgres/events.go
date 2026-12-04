package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
)

// EventStore — outbox событий оповещения (router_command_events, ADR-0025).
type EventStore struct {
	pool *pgxpool.Pool
}

// NewEventStore создаёт хранилище событий над пулом.
func NewEventStore(pool *pgxpool.Pool) *EventStore {
	return &EventStore{pool: pool}
}

const publishSelectSQL = `SELECT event_id::text, command_id::text, event_type, payload
FROM router_command_events WHERE published_at IS NULL ORDER BY created_at LIMIT $1 FOR UPDATE SKIP LOCKED`

const publishMarkSQL = `UPDATE router_command_events SET published_at = now() WHERE event_id = ANY($1::uuid[])`

// stuckPayload — полезная нагрузка события COMMAND_STUCK (data-model.md, jsonb_build_object).
type stuckPayload struct {
	RouterID    string    `json:"router_id"`
	CommandType string    `json:"command_type"`
	SentAt      time.Time `json:"sent_at"`
}

func parseStuckPayload(raw []byte) (stuckPayload, error) {
	var p stuckPayload
	if err := json.Unmarshal(raw, &p); err != nil {
		return stuckPayload{}, fmt.Errorf("нагрузка события: %w", err)
	}
	return p, nil
}

// PublishPending — «Публикация событий»: транзакция — выборка пачкой (FOR UPDATE SKIP LOCKED) → deliver (строки лога)
// → отметка published_at → COMMIT. Ошибка deliver — откат: события остаются неотправленными.
func (s *EventStore) PublishPending(ctx context.Context, batch int, deliver func(context.Context, []model.Event) error) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	rows, err := tx.Query(ctx, publishSelectSQL, batch)
	if err != nil {
		return 0, err
	}
	var evs []model.Event
	var ids []string
	for rows.Next() {
		var ev model.Event
		var evType string
		var payload []byte
		if err := rows.Scan(&ev.ID, &ev.CommandID, &evType, &payload); err != nil {
			rows.Close()
			return 0, err
		}
		p, err := parseStuckPayload(payload)
		if err != nil {
			rows.Close()
			return 0, err
		}
		ev.Type = model.EventType(evType)
		ev.RouterID = p.RouterID
		ev.CommandType = model.CommandType(p.CommandType)
		ev.SentAt = p.SentAt
		evs = append(evs, ev)
		ids = append(ids, ev.ID)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(evs) == 0 {
		return 0, nil
	}

	if err := deliver(ctx, evs); err != nil {
		return 0, err // откат в defer
	}
	if _, err := tx.Exec(ctx, publishMarkSQL, ids); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(evs), nil
}

// PendingEvents — число неотправленных событий (router_manager_events_pending).
func (s *EventStore) PendingEvents(ctx context.Context) (int64, error) {
	var n int64
	err := s.pool.QueryRow(ctx, `SELECT count(*) FROM router_command_events WHERE published_at IS NULL`).Scan(&n)
	return n, err
}
