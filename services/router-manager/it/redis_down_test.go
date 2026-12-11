//go:build integration

package it

import (
	"testing"
	"time"

	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
)

// T032 (FR-013, R6, R23): Redis на паузе — создание, выдача и ответ идут через PostgreSQL в сроки вызова.

func TestWorksWithRedisPaused(t *testing.T) {
	resetReplayMode(t)
	// Срок снятия режима PostgreSQL для проверки одноразовости: ROUTER_AUTH_REPLAY_TTL ≥ 2 × ROUTER_AUTH_MAX_SKEW.
	// По умолчанию (120 с) окно режима PostgreSQL не закрывается внутри теста: каждый опрос пишет в
	// router_auth_replay и даёт SQL-выражения, поэтому проверка «0 SQL» после паузы сделана с коротким окном.
	inst := startInstance(t, instanceOpts{env: quietLoops(map[string]string{
		"ROUTER_AUTH_MAX_SKEW":   "2s",
		"ROUTER_AUTH_REPLAY_TTL": "4s",
	})})
	kr := stk.keyring()
	cli := p6cDialAgent(t, inst.Addr())
	admin := dialAdmin(t, inst.Addr())
	tok := clientToken(t, "router-manager-consumer")
	router := p6cRouterID("p6c32a")
	empty := p6cRouterID("p6c32b")

	redisPause(t)

	// Создание.
	start := time.Now()
	created := p6cCreate(t, admin, tok, router)
	t.Logf("создание на паузе Redis: %v", time.Since(start))
	if !created.GetCreated() {
		t.Fatalf("created = false для новой команды на паузе Redis")
	}
	commandID := created.GetCommand().GetCommandId()

	// Выдача.
	start = time.Now()
	resp, err := p6cPoll(t, cli, kr, router)
	t.Logf("выдача на паузе Redis: %v", time.Since(start))
	if err != nil {
		t.Fatalf("опрос на паузе Redis: %v", err)
	}
	if resp.GetCommand().GetCommandId() != commandID {
		t.Fatalf("опрос на паузе Redis вернул %v, ожидалась команда %s", resp.GetCommand(), commandID)
	}

	// Ответ роутера.
	start = time.Now()
	rep, err := p6cReport(t, cli, kr, router, commandID, routerv1.CommandOutcome_COMMAND_OUTCOME_SUCCESS, "тест: выполнено")
	t.Logf("ответ на паузе Redis: %v", time.Since(start))
	if err != nil {
		t.Fatalf("ответ на паузе Redis: %v", err)
	}
	if !rep.GetApplied() {
		t.Errorf("ответ на паузе Redis не записан (applied = false)")
	}

	// Подписи роутера приняты через PostgreSQL: строки router_auth_replay есть для опроса и ответа.
	if n := dbCount(t, "SELECT count(*) FROM router_auth_replay WHERE router_id = $1", router); n < 2 {
		t.Errorf("строк router_auth_replay для роутера = %d, ожидалось не меньше 2 (опрос и ответ)", n)
	}

	redisUnpause(t)
	// Режим PostgreSQL держится ROUTER_AUTH_REPLAY_TTL после последней ошибки Redis: ждём его конца.
	time.Sleep(5 * time.Second)

	// Пустой роутер после снятия паузы: первый опрос идёт в базу и записывает «нет команды», второй — из кэша.
	inst.ResetSQL()
	if _, err := p6cPoll(t, cli, kr, empty); err != nil {
		t.Fatalf("первый пустой опрос после паузы: %v", err)
	}
	firstSQL := inst.SQLCount()
	if firstSQL == 0 {
		t.Errorf("первый пустой опрос после паузы не обратился к базе")
	}
	inst.ResetSQL()
	resp, err = p6cPoll(t, cli, kr, empty)
	if err != nil {
		t.Fatalf("второй пустой опрос после паузы: %v", err)
	}
	if resp.GetCommand() != nil {
		t.Fatalf("второй пустой опрос вернул команду")
	}
	t.Logf("SQL: первый пустой опрос %d, второй %d", firstSQL, inst.SQLCount())
	if n := inst.SQLCount(); n != 0 {
		t.Errorf("второй пустой опрос после паузы: SQL = %d, ожидался 0 (кэш восстановлен)", n)
	}
}
