//go:build integration

package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/port"
)

// T020 (R4, R24): дедлайн прерывает запрос, пул исправен; классификация ошибки создания.

// TestQueryDeadlineInterruptsAndPoolRecovers — R4: pg_sleep(2) с дедлайном 200 мс возвращается ≤ 400 мс.
func TestQueryDeadlineInterruptsAndPoolRecovers(t *testing.T) {
	env := startPG(t)
	pool := env.servicePool(t)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := pool.Exec(ctx, "SELECT pg_sleep(2)")
	elapsed := time.Since(start)

	if err == nil {
		t.Fatalf("pg_sleep(2) с дедлайном 200 мс не прервался")
	}
	if !errors.Is(err, context.DeadlineExceeded) && !pgconn.Timeout(err) {
		t.Fatalf("ошибка = %v, want срок контекста (DEADLINE_EXCEEDED)", err)
	}
	if elapsed > 400*time.Millisecond {
		t.Fatalf("возврат через %v, want ≤ 400 мс", elapsed)
	}

	var one int
	if err := pool.QueryRow(context.Background(), "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("после прерывания SELECT 1 = %d, %v; want пул исправен", one, err)
	}
}

// TestCreateNotAppliedWhenServerStoppedBeforeConnect — PostgreSQL остановлен до вызова, пул без живых соединений:
// команда точно не создана → port.ErrNotApplied (COMMAND_NOT_CREATED).
func TestCreateNotAppliedWhenServerStoppedBeforeConnect(t *testing.T) {
	env := startPG(t)
	ctx := context.Background()
	if err := env.ctr.Stop(ctx, nil); err != nil {
		t.Fatalf("остановка PostgreSQL: %v", err)
	}

	// Пул создаём уже после остановки: соединений ещё не было.
	repo := NewRepository(env.servicePool(t))
	_, created, err := repo.Create(ctx, newPending(t, "r-down", "req-1"))
	if created {
		t.Fatalf("created = true при остановленном PostgreSQL")
	}
	if !errors.Is(err, port.ErrNotApplied) {
		t.Fatalf("ошибка = %v, want port.ErrNotApplied (SafeToRetry: до отправки данных)", err)
	}
}

// TestCreateNotAppliedWhenServerRejectsExpression — отказ выражения сервером (CHECK) → port.ErrNotApplied.
func TestCreateNotAppliedWhenServerRejectsExpression(t *testing.T) {
	env := startPG(t)
	ctx := context.Background()
	repo := NewRepository(env.servicePool(t))

	bad := newPending(t, "r-check", "req-1")
	bad.Type = "BOGUS" // домен такого не пропускает; проверяем сервер (CHECK command_type)
	_, _, err := repo.Create(ctx, bad)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		t.Fatalf("ошибка = %v, want *pgconn.PgError", err)
	}
	if !errors.Is(err, port.ErrNotApplied) {
		t.Fatalf("ошибка = %v, want port.ErrNotApplied", err)
	}
	if n := env.count(t, "SELECT count(*) FROM router_commands WHERE router_id = 'r-check'"); n != 0 {
		t.Fatalf("строк после отказа = %d, want 0", n)
	}
}

// TestCreateUnknownWhenDeadlineAfterSend — срок истёк после отправки INSERT: строка с тем же ключом занята
// соседней транзакцией, INSERT ждёт её → результат неизвестен (не ErrNotApplied), пул исправен после.
func TestCreateUnknownWhenDeadlineAfterSend(t *testing.T) {
	env := startPG(t)
	ctx := context.Background()
	pool := env.servicePool(t)
	repo := NewRepository(pool)

	holder, err := env.super.Begin(ctx)
	if err != nil {
		t.Fatalf("соседняя транзакция: %v", err)
	}
	defer func() { _ = holder.Rollback(context.Background()) }()
	if _, err := holder.Exec(ctx,
		"INSERT INTO router_commands (command_id, router_id, command_type, request_id, status, created_by) VALUES (gen_random_uuid(), 'r-lock', 'REBOOT', 'req-lock', 'NEW', 'it')"); err != nil {
		t.Fatalf("блокирующая вставка: %v", err)
	}

	cctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	_, _, err = repo.Create(cctx, newPending(t, "r-lock", "req-lock"))
	if err == nil {
		t.Fatalf("создание при блокировке вернуло успех")
	}
	if errors.Is(err, port.ErrNotApplied) {
		t.Fatalf("ошибка = %v: после отправки INSERT результат неизвестен, ErrNotApplied недопустим", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) && !pgconn.Timeout(err) {
		t.Fatalf("ошибка = %v, want срок контекста", err)
	}

	if err := holder.Rollback(ctx); err != nil {
		t.Fatalf("откат соседней транзакции: %v", err)
	}
	var one int
	if err := pool.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("после срока SELECT 1 = %d, %v; want пул исправен", one, err)
	}
}
