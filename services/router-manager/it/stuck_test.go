//go:build integration

package it

import (
	"context"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gluhov-d/iot-platform/services/router-manager/emulator"
	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

// Зависшие команды (R25, FR-009–FR-011, SC-004): роутер получил команду и молчит; проход зависших переводит её в
// FAILED(TIMEOUT) вместе с событием в outbox, событие уходит строкой command_stuck в лог. Срок ответа и такты — короткие
// (параметры экземпляра), а не ожидание с запасом.

const (
	stuckSentTimeout = "2s"
	stuckTick        = "200ms"
	stuckSilentWait  = 20 * time.Second
	metricStuck      = "router_manager_commands_stuck_total"
	metricLate       = "router_manager_late_reports_total"
)

// stuckEnv — сроки зависших для экземпляра: срок ответа 2 с, проход и публикация — каждые 200 мс.
// publish — интервал публикации событий (для сценария «публикации нет»).
func stuckEnv(publish string) map[string]string {
	return map[string]string{
		"ROUTER_COMMAND_SENT_TIMEOUT":   stuckSentTimeout,
		"ROUTER_STUCK_SCAN_INTERVAL":    stuckTick,
		"ROUTER_EVENT_PUBLISH_INTERVAL": publish,
	}
}

// silentFleet — роутеры флота, которые получают команды и молчат (доля молчания 1.0).
func silentFleet(prefix string, routers int) emulator.Settings {
	return emulator.Settings{CallTimeout: 5 * time.Second,
		Routers:      routers,
		Prefix:       prefix,
		PollInterval: 50 * time.Millisecond,
		SilentRate:   1.0,
		Seed:         1,
	}
}

// consumerToken — токен router-manager-consumer для вызовов администратора.
func consumerToken(t *testing.T) string {
	t.Helper()
	return clientToken(t, "router-manager-consumer")
}

// createCommand создаёт команду роутеру через экземпляр и возвращает её идентификатор.
func createCommand(t *testing.T, cli routerv1.RouterAdminServiceClient, tok, router string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(withToken(context.Background(), tok), 5*time.Second)
	defer cancel()
	resp, err := cli.CreateCommand(ctx, createReq(router))
	if err != nil {
		t.Fatalf("создание команды роутеру %s: %v", router, err)
	}
	if !resp.GetCreated() {
		t.Fatalf("команда роутеру %s не создана (created = false)", router)
	}
	return resp.GetCommand().GetCommandId()
}

// eventsByCommand — идентификатор события outbox по команде для роутеров с префиксом (проверка под суперпользователем).
func eventsByCommand(t *testing.T, prefix string) map[string]string {
	t.Helper()
	rows, err := stk.pgSuper.Query(context.Background(), `SELECT e.command_id::text, e.event_id::text
FROM router_command_events e JOIN router_commands c ON c.command_id = e.command_id
WHERE c.router_id LIKE $1`, prefix+"%")
	if err != nil {
		t.Fatalf("события команд: %v", err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var cmd, ev string
		if err := rows.Scan(&cmd, &ev); err != nil {
			t.Fatalf("разбор событий: %v", err)
		}
		if _, dup := out[cmd]; dup {
			t.Fatalf("у команды %s больше одного события", cmd)
		}
		out[cmd] = ev
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("события команд: %v", err)
	}
	return out
}

// published — событие с идентификатором опубликовано (published_at проставлен).
func published(t *testing.T, eventID string) bool {
	t.Helper()
	return dbCount(t, `SELECT count(*) FROM router_command_events WHERE event_id = $1::uuid AND published_at IS NOT NULL`, eventID) == 1
}

// requireFailedTimeout проверяет через GetCommand статус FAILED с причиной TIMEOUT.
func requireFailedTimeout(t *testing.T, cli routerv1.RouterAdminServiceClient, tok, id string) {
	t.Helper()
	got := waitStatus(t, cli, tok, id, routerv1.CommandStatus_COMMAND_STATUS_FAILED)
	if got.GetFailureReason() != routerv1.FailureReason_FAILURE_REASON_TIMEOUT {
		t.Errorf("команда %s: failure_reason = %v, ожидался TIMEOUT", id, got.GetFailureReason())
	}
}

// TestStuckCommandFailsWithAlertEvent: 20 команд на два экземпляра, роутеры молчат; все команды FAILED(TIMEOUT),
// у каждой ровно одно событие, у каждого события строка command_stuck в логе (с тем же event_id), неотправленных
// событий после прогона нет, метрика зависших выросла на число переведённых команд.
func TestStuckCommandFailsWithAlertEvent(t *testing.T) {
	const n = 20
	const prefix = "t29-"

	// Команды SENT, оставшиеся от прошлых тестов пакета, тоже переведёт проход: учитываем их в ожидаемом счётчике.
	stale := dbCount(t, `SELECT count(*) FROM router_commands WHERE status = 'SENT'`)

	a := startInstance(t, instanceOpts{env: stuckEnv(stuckTick)})
	b := startInstance(t, instanceOpts{env: stuckEnv(stuckTick)})
	startMultiFleet(t, []string{a.Addr(), b.Addr()}, silentFleet(prefix, n), nil)

	tok := consumerToken(t)
	clients := map[string]routerv1.RouterAdminServiceClient{a.Addr(): dialAdmin(t, a.Addr()), b.Addr(): dialAdmin(t, b.Addr())}
	ids := make([]string, 0, n)
	for i := 1; i <= n; i++ {
		inst := a
		if i%2 == 0 {
			inst = b
		}
		ids = append(ids, createCommand(t, clients[inst.Addr()], tok, fmt.Sprintf("%s%d", prefix, i)))
	}

	waitFor(t, stuckSilentWait, "все команды FAILED(TIMEOUT)", func() bool {
		return dbCount(t, `SELECT count(*) FROM router_commands WHERE router_id LIKE $1 AND status = 'FAILED' AND failure_reason = 'TIMEOUT'`, prefix+"%") == n
	})
	for _, id := range ids {
		requireFailedTimeout(t, clients[b.Addr()], tok, id)
	}

	// Ровно одно событие на команду (UNIQUE (command_id, event_type) и проверка по команде).
	if got := dbCount(t, `SELECT count(*) FROM router_commands c WHERE c.router_id LIKE $1
		AND (SELECT count(*) FROM router_command_events e WHERE e.command_id = c.command_id) = 1`, prefix+"%"); got != n {
		t.Fatalf("команд с ровно одним событием = %d, ожидалось %d", got, n)
	}

	// Неотправленных событий после прогона нет.
	waitFor(t, 15*time.Second, "все события опубликованы", func() bool {
		return dbCount(t, `SELECT count(*) FROM router_command_events e JOIN router_commands c ON c.command_id = e.command_id
			WHERE c.router_id LIKE $1 AND e.published_at IS NULL`, prefix+"%") == 0
	})

	// Строки command_stuck с command_id и event_id из базы — со стороны обоих экземпляров.
	events := eventsByCommand(t, prefix)
	insts := map[string]*instance{"a": a, "b": b}
	covered := map[string]bool{}
	waitFor(t, 15*time.Second, "строка command_stuck у каждой команды", func() bool {
		for k := range covered {
			delete(covered, k)
		}
		for _, l := range stuckLogs(insts) {
			if events[l.commandID] == l.eventID {
				covered[l.commandID] = true
			}
		}
		return len(covered) == n
	})
	if len(covered) != n {
		t.Errorf("команд со строкой command_stuck = %d, ожидалось %d", len(covered), n)
	}

	// Метрика зависших: сумма по экземплярам = переведённые команды (включая оставшиеся от прошлых тестов).
	if got := counterSum(t, a.metrics, metricStuck) + counterSum(t, b.metrics, metricStuck); got != float64(n+stale) {
		t.Errorf("router_manager_commands_stuck_total = %v, ожидалось %d", got, n+stale)
	}
}

// TestStuckCommandLoggedAtErrorLevel: при LOG_LEVEL=ERROR строка command_stuck (уровень WARN) всё равно пишется для каждой
// зависшей команды (FR-010, FR-011, ADR-0025), и событие outbox опубликовано (published_at проставлен).
func TestStuckCommandLoggedAtErrorLevel(t *testing.T) {
	const n = 3
	const prefix = "t52-"

	env := stuckEnv(stuckTick)
	env["LOG_LEVEL"] = "ERROR"
	inst := startInstance(t, instanceOpts{env: env})
	startMultiFleet(t, []string{inst.Addr()}, silentFleet(prefix, n), nil)

	tok := consumerToken(t)
	cli := dialAdmin(t, inst.Addr())
	ids := make([]string, 0, n)
	for i := 1; i <= n; i++ {
		ids = append(ids, createCommand(t, cli, tok, fmt.Sprintf("%s%d", prefix, i)))
	}

	waitFor(t, stuckSilentWait, "все команды FAILED(TIMEOUT)", func() bool {
		return dbCount(t, `SELECT count(*) FROM router_commands WHERE router_id LIKE $1 AND status = 'FAILED' AND failure_reason = 'TIMEOUT'`, prefix+"%") == n
	})
	waitFor(t, 15*time.Second, "все события опубликованы", func() bool {
		return dbCount(t, `SELECT count(*) FROM router_command_events e JOIN router_commands c ON c.command_id = e.command_id
			WHERE c.router_id LIKE $1 AND e.published_at IS NULL`, prefix+"%") == 0
	})

	events := eventsByCommand(t, prefix)
	covered := map[string]int{}
	for _, l := range stuckLogs(map[string]*instance{"a": inst}) {
		if events[l.commandID] == l.eventID {
			covered[l.commandID]++
		}
	}
	for _, id := range ids {
		if covered[id] == 0 {
			t.Errorf("команда %s: строки command_stuck с command_id и event_id при LOG_LEVEL=ERROR нет", id)
		}
		evID, ok := events[id]
		if !ok {
			t.Errorf("команда %s: события в outbox нет", id)
			continue
		}
		if !published(t, evID) {
			t.Errorf("команда %s: событие %s не опубликовано", id, evID)
		}
	}
}

// TestStuckEventSurvivesInstanceStop: событие не теряется, если экземпляр остановлен в середине публикации (R25, FR-011).
func TestStuckEventSurvivesInstanceStop(t *testing.T) {
	t.Run("stop_before_log", func(t *testing.T) {
		// Публикация остановлена до записи строки: строки первого экземпляра нет, второй публикует сам.
		bl, wrap := newBlockingEventLog(false)
		a := startInstance(t, instanceOpts{env: stuckEnv(stuckTick), eventWrap: wrap})
		startMultiFleet(t, []string{a.Addr()}, silentFleet("t29a-", 1), nil)
		tok := consumerToken(t)
		cliA := dialAdmin(t, a.Addr())
		cmd := createCommand(t, cliA, tok, "t29a-1")

		evID := awaitHit(t, bl)
		a.Kill()
		b := startInstance(t, instanceOpts{env: stuckEnv(stuckTick)})

		waitFor(t, 20*time.Second, "событие опубликовано вторым экземпляром", func() bool { return published(t, evID) })
		assertStuckLines(t, map[string]*instance{"a": a, "b": b}, evID, cmd, map[string]int{"a": 0, "b": 1})
		requireFailedTimeout(t, dialAdmin(t, b.Addr()), tok, cmd)
	})

	t.Run("stop_after_log", func(t *testing.T) {
		// Строка записана, подтверждения нет: второй экземпляр публикует то же событие ещё раз (дубль строки допустим).
		bl, wrap := newBlockingEventLog(true)
		a := startInstance(t, instanceOpts{env: stuckEnv(stuckTick), eventWrap: wrap})
		startMultiFleet(t, []string{a.Addr()}, silentFleet("t29b-", 1), nil)
		tok := consumerToken(t)
		cliA := dialAdmin(t, a.Addr())
		cmd := createCommand(t, cliA, tok, "t29b-1")

		evID := awaitHit(t, bl)
		a.Kill()
		b := startInstance(t, instanceOpts{env: stuckEnv(stuckTick)})

		waitFor(t, 20*time.Second, "событие опубликовано вторым экземпляром", func() bool { return published(t, evID) })
		assertStuckLines(t, map[string]*instance{"a": a, "b": b}, evID, cmd, map[string]int{"a": 1, "b": 1})
		if n := dbCount(t, `SELECT count(*) FROM router_command_events WHERE event_id = $1::uuid`, evID); n != 1 {
			t.Errorf("строк события = %d, ожидалась 1", n)
		}
	})

	t.Run("restart_single_instance", func(t *testing.T) {
		// Единственный экземпляр переводит команду в FAILED и не успевает опубликовать событие; новый экземпляр на той же
		// базе публикует его (схема rm-stuck: ветка «один экземпляр → перезапуск»).
		a := startInstance(t, instanceOpts{env: stuckEnv("1h")})
		startMultiFleet(t, []string{a.Addr()}, silentFleet("t29c-", 1), nil)
		tok := consumerToken(t)
		cliA := dialAdmin(t, a.Addr())
		cmd := createCommand(t, cliA, tok, "t29c-1")

		waitFor(t, stuckSilentWait, "команда FAILED и событие ждёт публикации", func() bool {
			return dbCount(t, `SELECT count(*) FROM router_command_events WHERE command_id = $1::uuid AND published_at IS NULL`, cmd) == 1
		})
		evID := eventsByCommand(t, "t29c-")[cmd]
		a.Kill()
		b := startInstance(t, instanceOpts{env: stuckEnv(stuckTick)})

		waitFor(t, 20*time.Second, "событие опубликовано после перезапуска", func() bool { return published(t, evID) })
		assertStuckLines(t, map[string]*instance{"a": a, "b": b}, evID, cmd, map[string]int{"a": 0, "b": 1})
	})
}

// awaitHit ждёт остановки публикации на событии и возвращает его идентификатор.
func awaitHit(t *testing.T, bl *blockingEventLog) string {
	t.Helper()
	select {
	case id := <-bl.hit:
		return id
	case <-time.After(stuckSilentWait):
		t.Fatal("публикация не дошла до точки остановки")
		return ""
	}
}

// assertStuckLines проверяет число строк command_stuck с event_id по экземплярам и привязку к команде.
func assertStuckLines(t *testing.T, insts map[string]*instance, evID, cmd string, want map[string]int) {
	t.Helper()
	count := map[string]int{}
	for _, l := range stuckLogs(insts) {
		if l.eventID != evID {
			continue
		}
		count[l.instance]++
		if l.commandID != cmd {
			t.Errorf("строка события %s: command_id = %s, ожидался %s", evID, l.commandID, cmd)
		}
	}
	for name, n := range want {
		if count[name] != n {
			t.Errorf("экземпляр %s: строк command_stuck с event_id %s = %d, ожидалось %d", name, evID, count[name], n)
		}
	}
}

// TestLateReportAfterTimeout: ответ роутера на команду, уже переведённую в TIMEOUT, не применяется (applied = false),
// статус остаётся FAILED, счётчик поздних ответов растёт (FR-010).
func TestLateReportAfterTimeout(t *testing.T) {
	const router = "t29l-1"
	inst := startInstance(t, instanceOpts{env: stuckEnv(stuckTick)})
	cli := dialAdmin(t, inst.Addr())
	agent := dialAgent(t, inst.Addr())
	tok := consumerToken(t)
	id := createCommand(t, cli, tok, router)

	// Роутер забирает команду (SENT), затем молчит до срока.
	pollCtx, cancelPoll := context.WithTimeout(signedRouterCtx(t, context.Background(), methodPoll, router, routerauth.Body{}), 5*time.Second)
	polled, err := agent.PollCommand(pollCtx, &routerv1.PollCommandRequest{})
	cancelPoll()
	if err != nil {
		t.Fatalf("опрос роутера: %v", err)
	}
	if polled.GetCommand().GetCommandId() != id {
		t.Fatalf("опрос вернул команду %q, ожидалась %q", polled.GetCommand().GetCommandId(), id)
	}
	requireFailedTimeout(t, cli, tok, id)

	outcome := routerv1.CommandOutcome_COMMAND_OUTCOME_SUCCESS
	const msg = "поздний ответ (тест)"
	reportCtx, cancelReport := context.WithTimeout(signedRouterCtx(t, context.Background(), methodReport, router,
		routerauth.Body{CommandID: id, Outcome: outcome.String(), Message: msg}), 5*time.Second)
	defer cancelReport()
	resp, err := agent.ReportResult(reportCtx, &routerv1.ReportResultRequest{CommandId: id, Outcome: outcome, Message: msg})
	if st, _ := status.FromError(err); st.Code() != codes.OK {
		t.Fatalf("поздний ответ: код %v, ожидался OK", st.Code())
	}
	if resp.GetApplied() {
		t.Errorf("поздний ответ: applied = true, ожидалось false")
	}
	if resp.GetStatus() != routerv1.CommandStatus_COMMAND_STATUS_FAILED {
		t.Errorf("поздний ответ: статус %v, ожидался FAILED", resp.GetStatus())
	}
	if got := counterSum(t, inst.metrics, metricLate); got != 1 {
		t.Errorf("router_manager_late_reports_total = %v, ожидалось 1", got)
	}
}
