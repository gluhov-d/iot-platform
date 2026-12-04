//go:build integration

package it

import (
	"context"
	"testing"
	"time"
)

// T031 (FR-012, SC-001, SC-002): негативный кэш «нет команды» и выдача не позже третьего опроса при паузе Redis на создании.

func TestRepeatedEmptyPollSkipsDatabase(t *testing.T) {
	resetReplayMode(t)
	inst := startInstance(t, instanceOpts{env: quietLoops(nil)})
	kr := stk.keyring()
	cli := p6cDialAgent(t, inst.Addr())
	router := p6cRouterID("p6c31a")

	// Первый опрос без команды идёт в базу и записывает «нет команды».
	inst.ResetSQL()
	if _, err := p6cPoll(t, cli, kr, router); err != nil {
		t.Fatalf("первый опрос: %v", err)
	}
	if n := inst.SQLCount(); n == 0 {
		t.Fatalf("первый опрос не обратился к базе: SQL = 0")
	}

	// Второй опрос: ответ из кэша, ни одного SQL-выражения.
	inst.ResetSQL()
	resp, err := p6cPoll(t, cli, kr, router)
	if err != nil {
		t.Fatalf("второй опрос: %v", err)
	}
	if resp.GetCommand() != nil {
		t.Fatalf("второй опрос вернул команду, ожидалась пустота")
	}
	if n := inst.SQLCount(); n != 0 {
		t.Errorf("второй опрос: SQL = %d, ожидался 0 (ответ из кэша)", n)
	}
}

func TestCommandIssuedByThirdPoll(t *testing.T) {
	// Сроки — как в продуктиве по соотношению: срок записи + срок вызова < 2 × интервал опроса (0,7 + 0,2 < 2 × 1 с).
	// Интервал отметки режима — в той же шкале: 1,5 × ROUTER_AUTH_MODE_POLL должна укладываться в половину срока вызова.
	inst := startInstance(t, instanceOpts{env: map[string]string{
		"ROUTER_NEG_CACHE_TTL":   "700ms",
		"ROUTER_REQUEST_TIMEOUT": "200ms",
		"ROUTER_AUTH_MODE_POLL":  "50ms",
	}})
	kr := stk.keyring()
	cli := p6cDialAgent(t, inst.Addr())
	admin := dialAdmin(t, inst.Addr())
	tok := clientToken(t, "router-manager-consumer")
	rdb := p6cRedisDirect(t)
	router := p6cRouterID("p6c31b")

	// Опрос до создания: запись «нет команды» стоит в кэше в момент создания.
	if _, err := p6cPoll(t, cli, kr, router); err != nil {
		t.Fatalf("опрос до создания: %v", err)
	}
	if n := p6cKeyExists(t, rdb, p6cNoneKey(router)); n != 1 {
		t.Fatalf("запись «нет команды» не стоит в кэше перед созданием (EXISTS = %d)", n)
	}

	// Redis приостановлен на время создания; сброс поколения уходит в буфер и выполняется после снятия паузы.
	redisPause(t)
	created := p6cCreate(t, admin, tok, router)
	redisUnpause(t)
	if !created.GetCreated() {
		t.Fatalf("created = false для новой команды")
	}
	commandID := created.GetCommand().GetCommandId()

	// Опросы роутера: первый сразу после создания, далее с интервалом 1 с. Команда — не позже третьего.
	got := 0
	for n := 1; n <= 3; n++ {
		if n > 1 {
			time.Sleep(time.Second)
		}
		resp, err := p6cPoll(t, cli, kr, router)
		if err != nil {
			t.Fatalf("опрос %d после создания: %v", n, err)
		}
		if cmd := resp.GetCommand(); cmd != nil {
			if cmd.GetCommandId() != commandID {
				t.Fatalf("опрос %d вернул чужую команду %s, ожидалась %s", n, cmd.GetCommandId(), commandID)
			}
			got = n
			break
		}
	}
	t.Logf("RESULT_POLL_NUMBER=%d", got)
	if got == 0 {
		t.Errorf("команда не получена за три опроса после создания")
	}
}

// FR-004: после ответа CreateCommand запись «нет команды» роутера удалена, а поколение роутера в Redis изменилось.
func TestCreateClearsNoneKeyAndBumpsGeneration(t *testing.T) {
	resetReplayMode(t)
	inst := startInstance(t, instanceOpts{env: quietLoops(nil)})
	kr := stk.keyring()
	cli := p6cDialAgent(t, inst.Addr())
	admin := dialAdmin(t, inst.Addr())
	tok := clientToken(t, "router-manager-consumer")
	rdb := p6cRedisDirect(t)
	router := p6cRouterID("p6c04a")

	if _, err := p6cPoll(t, cli, kr, router); err != nil {
		t.Fatalf("опрос до создания: %v", err)
	}
	if n := p6cKeyExists(t, rdb, p6cNoneKey(router)); n != 1 {
		t.Fatalf("запись «нет команды» не стоит после пустого опроса (EXISTS = %d)", n)
	}
	genKey := "router:cmd:gen:v1:" + router
	before, _ := rdb.Get(context.Background(), genKey).Result()

	created := p6cCreate(t, admin, tok, router)
	if !created.GetCreated() {
		t.Fatalf("created = false для новой команды")
	}
	if n := p6cKeyExists(t, rdb, p6cNoneKey(router)); n != 0 {
		t.Errorf("после CreateCommand запись «нет команды» не удалена (EXISTS = %d)", n)
	}
	after, err := rdb.Get(context.Background(), genKey).Result()
	if err != nil || after == "" || after == before {
		t.Errorf("поколение роутера после CreateCommand: было %q, стало %q, err %v; ожидалось другое значение", before, after, err)
	}
}
