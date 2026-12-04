package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ModeStore — общая отметка режима PostgreSQL для экземпляров (router_auth_replay_mode, data-model.md, R27).
// Реализует auth.ModeStore. Время — часы PostgreSQL: у экземпляров часы могут расходиться.
type ModeStore struct {
	pool *pgxpool.Pool
}

// NewModeStore создаёт отметку режима над пулом.
func NewModeStore(pool *pgxpool.Pool) *ModeStore {
	return &ModeStore{pool: pool}
}

// activateSQL продлевает отметку: срок не уменьшается, сколько бы экземпляров ни писали.
const activateSQL = `INSERT INTO router_auth_replay_mode (id, pg_until) VALUES (1, now() + ($1::text)::interval)
ON CONFLICT (id) DO UPDATE SET pg_until = GREATEST(router_auth_replay_mode.pg_until, EXCLUDED.pg_until)`

// Activate ставит или продлевает отметку на ttl от текущего времени PostgreSQL.
func (s *ModeStore) Activate(ctx context.Context, ttl time.Duration) error {
	_, err := s.pool.Exec(ctx, activateSQL, fmt.Sprintf("%d microseconds", ttl.Microseconds()))
	return err
}

// activeSQL — режим включён сейчас и остаток в микросекундах (считает PostgreSQL).
const activeSQL = `SELECT pg_until > now(),
       (extract(epoch FROM greatest(pg_until - now(), interval '0')) * 1000000)::bigint
FROM router_auth_replay_mode WHERE id = 1`

// Active возвращает, включён ли режим, и его остаток; строки нет — режим выключен.
func (s *ModeStore) Active(ctx context.Context) (bool, time.Duration, error) {
	var active bool
	var micros int64
	err := s.pool.QueryRow(ctx, activeSQL).Scan(&active, &micros)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, 0, nil
	}
	if err != nil {
		return false, 0, err
	}
	return active, time.Duration(micros) * time.Microsecond, nil
}
