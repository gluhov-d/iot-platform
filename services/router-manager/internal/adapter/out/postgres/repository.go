// Package postgres — адаптер PostgreSQL: команды роутеров, outbox событий и резерв одноразовости подписи.
// Выражения — data-model.md; время выдачи, ответа и срока считает PostgreSQL (now()), не часы экземпляра.
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/config"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
)

// NewPool открывает пул к базе команд под учёткой сервиса (ROUTER_MANAGER_DB_USER / _PASSWORD).
// URL — адрес без учётки; трассировка подключения — otelpgx.
func NewPool(ctx context.Context, cfg config.DB) (*pgxpool.Pool, error) {
	pc, err := pgxpool.ParseConfig(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("адрес базы: %w", err)
	}
	pc.ConnConfig.User = cfg.User
	pc.ConnConfig.Password = cfg.Password
	pc.ConnConfig.ConnectTimeout = cfg.ConnectTimeout
	pc.ConnConfig.Tracer = otelpgx.NewTracer()
	pc.MaxConns = int32(cfg.MaxConns)
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, fmt.Errorf("пул базы: %w", err)
	}
	return pool, nil
}

// Repository — команды (router_commands) и проход зависших с очисткой резерва подписей.
type Repository struct {
	pool *pgxpool.Pool
}

// NewRepository создаёт репозиторий над пулом.
func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// cmdColumns — столбцы команды в порядке scanCommand.
const cmdColumns = `command_id::text, router_id, command_type, params, request_id, status,
	failure_reason, result_message, created_by, created_at, sent_at, finished_at`

const insertSQL = `INSERT INTO router_commands (command_id, router_id, command_type, params, request_id, status, created_by)
VALUES ($1::uuid, $2, $3, $4::jsonb, $5, 'NEW', $6)
ON CONFLICT (router_id, request_id) DO NOTHING
RETURNING ` + cmdColumns

const selectByRequestSQL = `SELECT ` + cmdColumns + ` FROM router_commands WHERE router_id = $1 AND request_id = $2`

const selectByIDSQL = `SELECT ` + cmdColumns + ` FROM router_commands WHERE command_id = $1::uuid`

const cancelSQL = `UPDATE router_commands SET status = 'CANCELLED', finished_at = now()
WHERE command_id = $1::uuid AND status = 'NEW' AND sent_at IS NULL
RETURNING ` + cmdColumns

// issueSQL — «Выдача» (research.md R1): самая старая NEW роутера переходит в SENT одним выражением.
const issueSQL = `UPDATE router_commands SET status = 'SENT', sent_at = now()
WHERE command_id = (
	SELECT command_id FROM router_commands WHERE router_id = $1 AND status = 'NEW'
	ORDER BY created_at, command_id LIMIT 1 FOR UPDATE SKIP LOCKED)
RETURNING ` + cmdColumns + `,
	EXISTS (SELECT 1 FROM router_commands o WHERE o.router_id = $1 AND o.status = 'NEW'
		AND o.command_id <> router_commands.command_id) AS more_pending`

// reportSQL — «Ответ»: условная запись итога, только для SENT этого роутера.
const reportSQL = `UPDATE router_commands SET status = $3, failure_reason = $4, result_message = $5, finished_at = now()
WHERE command_id = $1::uuid AND router_id = $2 AND status = 'SENT'
RETURNING ` + cmdColumns

// stuckSQL — «Зависшие»: перевод и событие в одном выражении (R25).
const stuckSQL = `WITH stuck AS (
	UPDATE router_commands SET status = 'FAILED', failure_reason = 'TIMEOUT', finished_at = now()
	WHERE command_id IN (
		SELECT command_id FROM router_commands WHERE status = 'SENT' AND sent_at < now() - ($1::text)::interval
		ORDER BY sent_at LIMIT $2 FOR UPDATE SKIP LOCKED)
	RETURNING command_id, router_id, command_type, sent_at)
INSERT INTO router_command_events (command_id, event_type, payload)
SELECT command_id, 'COMMAND_STUCK',
	jsonb_build_object('router_id', router_id, 'command_type', command_type, 'sent_at', sent_at)
FROM stuck
RETURNING command_id::text, payload`

const purgeReplaySQL = `DELETE FROM router_auth_replay WHERE ctid IN (
	SELECT ctid FROM router_auth_replay WHERE expires_at < now() LIMIT $1)`

// scanner — общий интерфейс pgx.Row и pgx.Rows для разбора одной строки команды.
type scanner interface {
	Scan(dest ...any) error
}

// scanCommand читает столбцы cmdColumns; дополнительные значения (more_pending) — через extra.
func scanCommand(row scanner, extra ...any) (model.Command, error) {
	var (
		cmd                model.Command
		cmdType, status    string
		params             []byte
		failure, result    *string
		sentAt, finishedAt *time.Time
	)
	dest := []any{&cmd.ID, &cmd.RouterID, &cmdType, &params, &cmd.RequestID, &status,
		&failure, &result, &cmd.CreatedBy, &cmd.CreatedAt, &sentAt, &finishedAt}
	if err := row.Scan(append(dest, extra...)...); err != nil {
		return model.Command{}, err
	}
	if err := json.Unmarshal(params, &cmd.Params); err != nil {
		return model.Command{}, fmt.Errorf("параметры команды: %w", err)
	}
	cmd.Type = model.CommandType(cmdType)
	cmd.Status = model.Status(status)
	if failure != nil {
		cmd.FailureReason = model.FailureReason(*failure)
	}
	if result != nil {
		cmd.ResultMessage = *result
	}
	if sentAt != nil {
		cmd.SentAt = *sentAt
	}
	if finishedAt != nil {
		cmd.FinishedAt = *finishedAt
	}
	return cmd, nil
}

// Create — «Создание»: вставка или чтение записи с тем же (router_id, request_id).
// Ошибка вставки классифицируется (errors.go): точно не выполнена → port.ErrNotApplied; иначе — результат неизвестен.
func (r *Repository) Create(ctx context.Context, cmd model.Command) (model.Command, bool, error) {
	params := cmd.Params
	if params == nil {
		params = map[string]string{}
	}
	raw, err := json.Marshal(params)
	if err != nil {
		return model.Command{}, false, fmt.Errorf("параметры команды: %w", err)
	}
	saved, err := scanCommand(r.pool.QueryRow(ctx, insertSQL,
		cmd.ID, cmd.RouterID, string(cmd.Type), raw, cmd.RequestID, cmd.CreatedBy))
	switch {
	case err == nil:
		return saved, true, nil
	case errors.Is(err, pgx.ErrNoRows):
		// конфликт: тот же вызов уже записан — отдаём его текущую запись
		existing, err := scanCommand(r.pool.QueryRow(ctx, selectByRequestSQL, cmd.RouterID, cmd.RequestID))
		if err != nil {
			return model.Command{}, false, err
		}
		return existing, false, nil
	default:
		return model.Command{}, false, classifyWrite(err)
	}
}

// IssueNext — «Выдача»: самая старая NEW роутера становится SENT. cmd == nil — команды нет.
func (r *Repository) IssueNext(ctx context.Context, routerID string) (*model.Command, bool, error) {
	var more bool
	cmd, err := scanCommand(r.pool.QueryRow(ctx, issueSQL, routerID), &more)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return &cmd, more, nil
}

// Get — «Чтение». Нет записи — model.ErrNotFound.
func (r *Repository) Get(ctx context.Context, commandID string) (model.Command, error) {
	cmd, err := scanCommand(r.pool.QueryRow(ctx, selectByIDSQL, commandID))
	if errors.Is(err, pgx.ErrNoRows) {
		return model.Command{}, model.ErrNotFound
	}
	return cmd, err
}

// FindByRequestID — сверка создания по паре (router_id, request_id).
func (r *Repository) FindByRequestID(ctx context.Context, routerID, requestID string) (model.Command, error) {
	cmd, err := scanCommand(r.pool.QueryRow(ctx, selectByRequestSQL, routerID, requestID))
	if errors.Is(err, pgx.ErrNoRows) {
		return model.Command{}, model.ErrNotFound
	}
	return cmd, err
}

// Cancel и выдача через Poll/Watch конкурируют за переход одной строки из NEW.
func (r *Repository) Cancel(ctx context.Context, commandID string) (model.Command, error) {
	cmd, err := scanCommand(r.pool.QueryRow(ctx, cancelSQL, commandID))
	if err == nil {
		return cmd, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return model.Command{}, err
	}
	cur, err := r.Get(ctx, commandID)
	if err != nil {
		return model.Command{}, err
	}
	if cur.Status == model.StatusCancelled {
		return cur, nil
	}
	return model.Command{}, model.ErrAlreadyIssued
}

// Report — «Ответ». applied = true: cur — запись после записи (с sent_at). applied = false: cur — текущая запись
// (повтор, поздний ответ, NEW). Нет записи или чужой роутер — model.ErrNotFound.
func (r *Repository) Report(ctx context.Context, routerID, commandID string, next model.Command) (bool, model.Command, error) {
	var failure any
	if next.FailureReason != "" {
		failure = string(next.FailureReason)
	}
	cmd, err := scanCommand(r.pool.QueryRow(ctx, reportSQL,
		commandID, routerID, string(next.Status), failure, next.ResultMessage))
	if err == nil {
		return true, cmd, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return false, model.Command{}, err
	}
	cur, err := r.Get(ctx, commandID)
	if err != nil {
		return false, model.Command{}, err
	}
	if cur.RouterID != routerID {
		return false, model.Command{}, model.ErrNotFound
	}
	return false, cur, nil
}

// StatusCounts — «Снимок статусов».
func (r *Repository) StatusCounts(ctx context.Context) (map[model.Status]int64, error) {
	rows, err := r.pool.Query(ctx, `SELECT status, count(*) FROM router_commands GROUP BY status`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[model.Status]int64{}
	for rows.Next() {
		var s string
		var n int64
		if err := rows.Scan(&s, &n); err != nil {
			return nil, err
		}
		out[model.Status(s)] = n
	}
	return out, rows.Err()
}

// FailStuck — «Зависшие»: команды SENT старше sentTimeout переходят в FAILED(TIMEOUT) пачкой до batch;
// в том же выражении пишутся события COMMAND_STUCK.
func (r *Repository) FailStuck(ctx context.Context, sentTimeout time.Duration, batch int) ([]model.StuckCommand, error) {
	rows, err := r.pool.Query(ctx, stuckSQL, fmt.Sprintf("%d microseconds", sentTimeout.Microseconds()), batch)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []model.StuckCommand
	for rows.Next() {
		var id string
		var payload []byte
		if err := rows.Scan(&id, &payload); err != nil {
			return nil, err
		}
		p, err := parseStuckPayload(payload)
		if err != nil {
			return nil, err
		}
		out = append(out, model.StuckCommand{
			CommandID: id,
			RouterID:  p.RouterID,
			Type:      model.CommandType(p.CommandType),
			SentAt:    p.SentAt,
		})
	}
	return out, rows.Err()
}

// PurgeExpiredReplays — очистка истёкших записей router_auth_replay, не больше batch за такт.
func (r *Repository) PurgeExpiredReplays(ctx context.Context, batch int) (int64, error) {
	tag, err := r.pool.Exec(ctx, purgeReplaySQL, batch)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}
