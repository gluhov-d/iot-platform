//go:build integration

package postgres

import (
	"context"
	"testing"
	"time"
)

// T060 (FR-018, R27): отметка режима PostgreSQL — срок по часам базы, продление не уменьшает срок, права роли сервиса.

// modeUntilEpoch — pg_until отметки в секундах эпохи (часы базы); строки нет — ошибка теста.
func modeUntilEpoch(t *testing.T, env *pgEnv) float64 {
	t.Helper()
	var sec float64
	if err := env.super.QueryRow(context.Background(),
		"SELECT extract(epoch FROM pg_until)::float8 FROM router_auth_replay_mode WHERE id = 1").Scan(&sec); err != nil {
		t.Fatalf("чтение pg_until: %v", err)
	}
	return sec
}

// Нет строки — режим выключен.
func TestModeStore_givenNoRow_whenActive_thenOff(t *testing.T) {
	env := startPG(t)
	s := NewModeStore(env.servicePool(t))

	active, remaining, err := s.Active(context.Background())
	if err != nil {
		t.Fatalf("Active без строки: %v", err)
	}
	if active || remaining != 0 {
		t.Fatalf("без строки: активен=%v, остаток=%v; ожидалось false и 0", active, remaining)
	}
}

// Activate создаёт строку с pg_until ≈ now() + ttl по часам базы; Active отдаёт остаток; после ttl режим выключен.
func TestModeStore_givenActivate_whenActiveThenAfterTTL_thenRemainingThenOff(t *testing.T) {
	env := startPG(t)
	s := NewModeStore(env.servicePool(t))
	ctx := context.Background()

	const ttl = 2 * time.Second
	if err := s.Activate(ctx, ttl); err != nil {
		t.Fatalf("Activate: %v", err)
	}
	if n := env.count(t, "SELECT count(*) FROM router_auth_replay_mode WHERE id = 1"); n != 1 {
		t.Fatalf("строк отметки %d, ожидалась 1", n)
	}
	var dbNow float64
	if err := env.super.QueryRow(ctx, "SELECT extract(epoch FROM now())::float8").Scan(&dbNow); err != nil {
		t.Fatalf("часы базы: %v", err)
	}
	if d := modeUntilEpoch(t, env) - dbNow; d < ttl.Seconds()-1 || d > ttl.Seconds()+1 {
		t.Fatalf("pg_until - now() = %.3f с, ожидалось около %v по часам PostgreSQL", d, ttl)
	}

	active, remaining, err := s.Active(ctx)
	if err != nil {
		t.Fatalf("Active: %v", err)
	}
	if !active || remaining <= 0 || remaining > ttl {
		t.Fatalf("сразу после Activate: активен=%v, остаток=%v; ожидалось true и (0; %v]", active, remaining, ttl)
	}

	time.Sleep(ttl + 500*time.Millisecond)
	active, remaining, err = s.Active(ctx)
	if err != nil {
		t.Fatalf("Active после срока: %v", err)
	}
	if active || remaining != 0 {
		t.Fatalf("после срока: активен=%v, остаток=%v; ожидалось false и 0", active, remaining)
	}
}

// Повторный Activate: меньший ttl не уменьшает pg_until, больший — увеличивает.
func TestModeStore_givenLongerMark_whenActivateWithShorterAndLonger_thenUntilOnlyGrows(t *testing.T) {
	env := startPG(t)
	s := NewModeStore(env.servicePool(t))
	ctx := context.Background()

	if err := s.Activate(ctx, 10*time.Second); err != nil {
		t.Fatalf("Activate 10 с: %v", err)
	}
	u1 := modeUntilEpoch(t, env)

	if err := s.Activate(ctx, 2*time.Second); err != nil {
		t.Fatalf("Activate 2 с: %v", err)
	}
	if u2 := modeUntilEpoch(t, env); u2 != u1 {
		t.Fatalf("меньший ttl изменил pg_until: %.6f → %.6f", u1, u2)
	}

	if err := s.Activate(ctx, 20*time.Second); err != nil {
		t.Fatalf("Activate 20 с: %v", err)
	}
	if u3 := modeUntilEpoch(t, env); u3 <= u1 {
		t.Fatalf("больший ttl не увеличил pg_until: %.6f → %.6f", u1, u3)
	}
}

// Роль приложения читает, вставляет и обновляет отметку, удалять её не может (data-model.md, GRANT).
func TestModeStore_givenServiceRole_whenPrivileges_thenSelectInsertUpdateNoDelete(t *testing.T) {
	env := startPG(t)
	pool := env.servicePool(t)

	var sel, ins, upd, del bool
	if err := pool.QueryRow(context.Background(),
		`SELECT has_table_privilege(current_user, 'router_auth_replay_mode', 'SELECT'),
		        has_table_privilege(current_user, 'router_auth_replay_mode', 'INSERT'),
		        has_table_privilege(current_user, 'router_auth_replay_mode', 'UPDATE'),
		        has_table_privilege(current_user, 'router_auth_replay_mode', 'DELETE')`).
		Scan(&sel, &ins, &upd, &del); err != nil {
		t.Fatalf("права роли: %v", err)
	}
	if !sel || !ins || !upd {
		t.Fatalf("роль сервиса: SELECT=%v INSERT=%v UPDATE=%v, ожидалось true", sel, ins, upd)
	}
	if del {
		t.Fatal("роль сервиса может удалять отметку режима: DELETE не выдан")
	}
}
