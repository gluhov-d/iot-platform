package postgres

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ReplayStore — резерв одноразовости подписи роутера в PostgreSQL (router_auth_replay, ADR-0023, research.md R23).
// Реализует auth.ReplayStore: Remember.
type ReplayStore struct {
	pool *pgxpool.Pool
}

// NewReplayStore создаёт резерв над пулом.
func NewReplayStore(pool *pgxpool.Pool) *ReplayStore {
	return &ReplayStore{pool: pool}
}

const rememberSQL = `INSERT INTO router_auth_replay (router_id, sig_hash, expires_at)
VALUES ($1, $2, now() + ($3::text)::interval)
ON CONFLICT (router_id, sig_hash) DO UPDATE SET expires_at = EXCLUDED.expires_at
WHERE router_auth_replay.expires_at < now()
RETURNING 1`

// Remember возвращает true, если подпись записана впервые (или прежняя запись истекла), false — повтор.
// В базе хранится SHA-256 подписи; срок ttl задаёт вызывающий.
func (s *ReplayStore) Remember(ctx context.Context, routerID, sig string, ttl time.Duration) (bool, error) {
	hash := sha256.Sum256([]byte(sig))
	var one int
	err := s.pool.QueryRow(ctx, rememberSQL, routerID, hash[:],
		fmt.Sprintf("%d microseconds", ttl.Microseconds())).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}
