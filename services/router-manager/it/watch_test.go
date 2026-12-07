//go:build integration

package it

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gluhov-d/iot-platform/services/router-manager/emulator"
	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/observability"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

// T088 (FR-027, ADR-0028, R28): потоковая выдача WatchCommands на двух экземплярах с общими PostgreSQL и Redis.
// Экземпляры собраны так же, как в main.go (startInstance): подписка Redis Pub/Sub, сигнал из Create, резервная проверка.

const (
	metricWatchStreams    = "router_manager_watch_streams"
	metricWatchDeliveries = "router_manager_watch_deliveries_total"
	metricCacheErrors     = "router_manager_cache_errors_total"
	// watchWait — срок ожидания доставки команды в поток там, где работает сигнал или короткий резерв.
	watchWait = 10 * time.Second
)

// gaugeValue — значение метрики-датчика без меток.
func gaugeValue(t *testing.T, m *observability.Metrics, name string) float64 {
	t.Helper()
	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("чтение метрик: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() == name {
			for _, mt := range mf.GetMetric() {
				return mt.GetGauge().GetValue()
			}
		}
	}
	return 0
}

// counterLabel — значение счётчика с меткой label=value.
func counterLabel(t *testing.T, m *observability.Metrics, name, label, value string) float64 {
	t.Helper()
	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("чтение метрик: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, mt := range mf.GetMetric() {
			for _, lp := range mt.GetLabel() {
				if lp.GetName() == label && lp.GetValue() == value {
					return mt.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

// watchHandle — открытый поток роутера: команды по мере прихода и итог потока.
type watchHandle struct {
	cmds   chan string
	done   chan error
	cancel context.CancelFunc
	rec    *recorder
}

// openWatchStream открывает WatchCommands роутера на экземпляре с подписью открытия, как у эмулятора.
func openWatchStream(t *testing.T, addr, router string) *watchHandle {
	t.Helper()
	cli := p6cDialAgent(t, addr)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ctx = signedRouterCtx(t, ctx, methodWatch, router, routerauth.Body{})
	st, err := cli.WatchCommands(ctx, &routerv1.WatchCommandsRequest{})
	if err != nil {
		t.Fatalf("WatchCommands: %v", err)
	}
	h := &watchHandle{cmds: make(chan string, 256), done: make(chan error, 1), cancel: cancel, rec: newRecorder()}
	go func() {
		for {
			resp, err := st.Recv()
			if err != nil {
				h.done <- err
				return
			}
			if id := resp.GetCommand().GetCommandId(); id != "" {
				h.rec.add(id)
				h.cmds <- id
			}
		}
	}()
	return h
}

// recv ждёт очередную команду потока.
func (h *watchHandle) recv(t *testing.T, limit time.Duration) string {
	t.Helper()
	select {
	case id := <-h.cmds:
		return id
	case err := <-h.done:
		t.Fatalf("поток закрыт до прихода команды: %v", err)
	case <-time.After(limit):
		t.Fatalf("команда в поток не пришла за %v", limit)
	}
	return ""
}

// waitStreams ждёт, пока экземпляр зарегистрирует n открытых потоков (датчик router_manager_watch_streams).
func waitStreams(t *testing.T, inst *instance, n float64) {
	t.Helper()
	waitFor(t, 5*time.Second, fmt.Sprintf("у экземпляра открыто потоков: %v", n), func() bool {
		return gaugeValue(t, inst.metrics, metricWatchStreams) == n
	})
}

// Команда, созданная на втором экземпляре, приходит в поток первого сразу по сигналу Redis, а не по резервной проверке:
// резерв — 30 с, доставка — секунды.
func TestWatchDeliversCommandFromOtherInstanceWithoutWaitingForFallback(t *testing.T) {
	resetReplayMode(t)
	env := map[string]string{"ROUTER_WATCH_FALLBACK_INTERVAL": "30s"}
	a, b := startInstance(t, instanceOpts{env: env}), startInstance(t, instanceOpts{env: env})
	router := p6cRouterID("w88a")
	w := openWatchStream(t, a.Addr(), router)
	waitStreams(t, a, 1)
	tok := consumerToken(t)

	started := time.Now()
	created := p6cCreate(t, dialAdmin(t, b.Addr()), tok, router)
	got := w.recv(t, watchWait)
	elapsed := time.Since(started)

	if got != created.GetCommand().GetCommandId() {
		t.Fatalf("в поток пришла команда %s, создана %s", got, created.GetCommand().GetCommandId())
	}
	t.Logf("создание на втором экземпляре → команда в потоке первого: %v (резерв 30 с)", elapsed)
	if elapsed > 5*time.Second {
		t.Errorf("доставка заняла %v: похоже на резервную проверку, а не на сигнал", elapsed)
	}
	if n := counterLabel(t, a.metrics, metricWatchDeliveries, "trigger", "notify"); n != 1 {
		t.Errorf("watch_deliveries{notify} = %v, want 1", n)
	}
	if n := counterLabel(t, a.metrics, metricWatchDeliveries, "trigger", "fallback"); n != 0 {
		t.Errorf("watch_deliveries{fallback} = %v, want 0", n)
	}
	// Выдача перевела команду в SENT.
	if n := dbCount(t, `SELECT count(*) FROM router_commands WHERE command_id::text = $1 AND status = 'SENT'`, got); n != 1 {
		t.Errorf("команда %s не в SENT после выдачи потоку", got)
	}
}

// Два потока одного роутера на разных экземплярах: каждая команда уходит ровно одному потоку и ровно один раз.
func TestWatchTwoStreamsOnTwoInstancesDeliverEachCommandExactlyOnce(t *testing.T) {
	resetReplayMode(t)
	a, b := startInstance(t, instanceOpts{}), startInstance(t, instanceOpts{})
	router := p6cRouterID("w88b")
	wa, wb := openWatchStream(t, a.Addr(), router), openWatchStream(t, b.Addr(), router)
	waitStreams(t, a, 1)
	waitStreams(t, b, 1)
	tok := consumerToken(t)
	admins := []routerv1.RouterAdminServiceClient{dialAdmin(t, a.Addr()), dialAdmin(t, b.Addr())}

	const total = 40
	ids := make([]string, total)
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := w; i < total; i += 8 {
				ctx, cancel := context.WithTimeout(withToken(context.Background(), tok), 10*time.Second)
				resp, err := admins[i%2].CreateCommand(ctx, createReq(router))
				cancel()
				if err != nil {
					t.Errorf("команда %d: %v", i, err)
					return
				}
				ids[i] = resp.GetCommand().GetCommandId()
			}
		}()
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}

	count := func() int { return len(wa.rec.snapshot()) + len(wb.rec.snapshot()) }
	waitFor(t, 30*time.Second, fmt.Sprintf("все %d команд доставлены в потоки", total), func() bool { return count() >= total })
	time.Sleep(time.Second) // лишняя доставка, если она есть, успела бы прийти

	seen := map[string]int{}
	for _, h := range []*watchHandle{wa, wb} {
		for id, n := range h.rec.snapshot() {
			seen[id] += n
		}
	}
	for _, id := range ids {
		if seen[id] != 1 {
			t.Errorf("команда %s доставлена %d раз, want 1", id, seen[id])
		}
	}
	if len(seen) != total {
		t.Errorf("доставлено различных команд %d, want %d", len(seen), total)
	}
	t.Logf("поток первого экземпляра получил %d, второго %d", len(wa.rec.snapshot()), len(wb.rec.snapshot()))
	if n := dbCount(t, `SELECT count(*) FROM router_commands WHERE router_id = $1 AND status = 'SENT'`, router); n != total {
		t.Errorf("команд в SENT = %d, want %d", n, total)
	}
}

// Redis на паузе: сигнал не отправляется (ошибка публикации ответ не меняет), команда приходит по резервной проверке базы.
func TestWatchRedisPausedDeliversCommandByFallbackCheck(t *testing.T) {
	resetReplayMode(t)
	inst := startInstance(t, instanceOpts{env: map[string]string{"ROUTER_WATCH_FALLBACK_INTERVAL": "500ms"}})
	router := p6cRouterID("w88c")
	w := openWatchStream(t, inst.Addr(), router)
	waitStreams(t, inst, 1)
	admin := dialAdmin(t, inst.Addr())
	tok := consumerToken(t)

	redisPause(t)
	started := time.Now()
	created := p6cCreate(t, admin, tok, router)
	got := w.recv(t, watchWait)
	t.Logf("создание при паузе Redis → команда в потоке: %v (резерв 500 мс)", time.Since(started))
	redisUnpause(t)

	if got != created.GetCommand().GetCommandId() {
		t.Fatalf("в поток пришла команда %s, создана %s", got, created.GetCommand().GetCommandId())
	}
	if n := counterLabel(t, inst.metrics, metricWatchDeliveries, "trigger", "fallback"); n < 1 {
		t.Errorf("watch_deliveries{fallback} = %v, want не меньше 1: команду вернула резервная проверка", n)
	}
	if n := counterLabel(t, inst.metrics, metricCacheErrors, "op", "wake"); n < 1 {
		t.Errorf("cache_errors{op=wake} = %v, want не меньше 1: сигнал при паузе Redis не опубликован", n)
	}
}

// Оборванный поток после выдачи: команда осталась SENT, ответа нет — проход зависших переводит её в FAILED (TIMEOUT).
func TestWatchBrokenStreamAfterIssueEndsInFailedTimeout(t *testing.T) {
	resetReplayMode(t)
	inst := startInstance(t, instanceOpts{env: stuckEnv("200ms")})
	router := p6cRouterID("w88d")
	w := openWatchStream(t, inst.Addr(), router)
	waitStreams(t, inst, 1)

	created := p6cCreate(t, dialAdmin(t, inst.Addr()), consumerToken(t), router)
	id := created.GetCommand().GetCommandId()
	if got := w.recv(t, watchWait); got != id {
		t.Fatalf("в поток пришла команда %s, создана %s", got, id)
	}
	w.cancel() // роутер пропал, не ответив
	select {
	case <-w.done:
	case <-time.After(5 * time.Second):
		t.Fatal("поток не закрылся после обрыва")
	}
	waitStreams(t, inst, 0)

	waitFor(t, stuckSilentWait, "команда FAILED (TIMEOUT)", func() bool {
		return dbCount(t, `SELECT count(*) FROM router_commands WHERE command_id::text = $1 AND status = 'FAILED' AND failure_reason = 'TIMEOUT'`, id) == 1
	})
	if n := w.rec.snapshot()[id]; n != 1 {
		t.Errorf("команда выдана потоку %d раз, want 1: после обрыва повторной выдачи нет", n)
	}
	if n := counterSum(t, inst.metrics, metricStuck); n < 1 {
		t.Errorf("%s = %v, want не меньше 1", metricStuck, n)
	}
}

// Срок жизни потока: сервер закрывает его статусом OK (клиент видит io.EOF) и освобождает место под поток.
func TestWatchStreamEndsWithOKAtMaxDuration(t *testing.T) {
	resetReplayMode(t)
	inst := startInstance(t, instanceOpts{env: map[string]string{
		"ROUTER_WATCH_FALLBACK_INTERVAL": "300ms",
		"ROUTER_WATCH_MAX_DURATION":      "1s",
		// срок отправки и проверка живости короче срока жизни потока (проверка конфигурации)
		"ROUTER_WATCH_SEND_TIMEOUT":     "300ms",
		"ROUTER_GRPC_KEEPALIVE_TIME":    "300ms",
		"ROUTER_GRPC_KEEPALIVE_TIMEOUT": "300ms",
	}})
	w := openWatchStream(t, inst.Addr(), p6cRouterID("w88e"))
	waitStreams(t, inst, 1)

	select {
	case err := <-w.done:
		if !errors.Is(err, io.EOF) {
			t.Fatalf("по сроку жизни: %v, want io.EOF (OK)", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("поток не закрылся по сроку жизни за 5 с (срок 1 с)")
	}
	waitStreams(t, inst, 0)
}

// Предел потоков экземпляра: сверх него — RESOURCE_EXHAUSTED, роутер возвращается к опросу.
func TestWatchRejectsStreamOverInstanceLimit(t *testing.T) {
	resetReplayMode(t)
	inst := startInstance(t, instanceOpts{env: map[string]string{"ROUTER_WATCH_MAX_STREAMS": "1"}})
	first := openWatchStream(t, inst.Addr(), p6cRouterID("w88f"))
	waitStreams(t, inst, 1)

	second := openWatchStream(t, inst.Addr(), p6cRouterID("w88g"))
	select {
	case err := <-second.done:
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("второй поток: %v, want ResourceExhausted", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("второй поток не отклонён за 5 с")
	}
	if got := gaugeValue(t, inst.metrics, metricWatchStreams); got != 1 {
		t.Errorf("открытых потоков = %v, want 1: отказанный не считается", got)
	}
	select {
	case err := <-first.done:
		t.Fatalf("первый поток закрыт: %v", err)
	default:
	}
}

// Штатная остановка экземпляра закрывает потоки статусом OK, не дожидаясь срока жизни (10 мин).
func TestWatchInstanceStopEndsStreamWithOK(t *testing.T) {
	resetReplayMode(t)
	inst := startInstance(t, instanceOpts{})
	w := openWatchStream(t, inst.Addr(), p6cRouterID("w88h"))
	waitStreams(t, inst, 1)

	begin := time.Now()
	inst.Stop()

	select {
	case err := <-w.done:
		if !errors.Is(err, io.EOF) {
			t.Fatalf("при остановке экземпляра: %v, want io.EOF (OK)", err)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("поток не закрылся при остановке экземпляра")
	}
	t.Logf("остановка экземпляра с открытым потоком: %v", time.Since(begin))
}

// Флот эмулятора в режиме watch на двух экземплярах: интервал опроса — час, значит команды приходят только потоком;
// каждая выдана один раз и завершена SUCCESS.
func TestWatchFleetOfRoutersOnTwoInstances(t *testing.T) {
	resetReplayMode(t)
	a, b := startInstance(t, instanceOpts{}), startInstance(t, instanceOpts{})
	prefix := fmt.Sprintf("w88fleet-%d-", time.Now().UnixNano()%1_000_000)
	const routers, commands = 10, 100
	rec := newRecorder()
	set := emulator.Settings{
		Mode: emulator.ModeWatch, CallTimeout: 5 * time.Second, WatchTimeout: time.Minute, Routers: routers, Prefix: prefix,
		PollInterval: time.Hour, ExecDelay: 10 * time.Millisecond, Seed: 5,
	}
	fleet := startMultiFleet(t, []string{a.Addr(), b.Addr()}, set, rec)
	waitFor(t, 15*time.Second, "потоки флота открыты на обоих экземплярах", func() bool {
		return gaugeValue(t, a.metrics, metricWatchStreams)+gaugeValue(t, b.metrics, metricWatchStreams) == routers
	})

	tok := consumerToken(t)
	admins := []routerv1.RouterAdminServiceClient{dialAdmin(t, a.Addr()), dialAdmin(t, b.Addr())}
	ids := make([]string, commands)
	for i := range ids {
		ctx, cancel := context.WithTimeout(withToken(context.Background(), tok), 10*time.Second)
		resp, err := admins[i%2].CreateCommand(ctx, createReq(fmt.Sprintf("%s%d", prefix, i%routers+1)))
		cancel()
		if err != nil {
			t.Fatalf("команда %d: %v", i, err)
		}
		ids[i] = resp.GetCommand().GetCommandId()
	}

	waitFor(t, 30*time.Second, fmt.Sprintf("%d итогов SUCCESS", commands), func() bool {
		return dbCount(t, `SELECT count(*) FROM router_commands WHERE router_id LIKE $1 AND status = 'SUCCESS'`, prefix+"%") == commands
	})
	counts := rec.snapshot()
	for _, id := range ids {
		if counts[id] != 1 {
			t.Errorf("команда %s выдана %d раз, want 1", id, counts[id])
		}
	}
	if polls := counterLabel(t, a.metrics, "router_manager_polls_total", "source", "db") +
		counterLabel(t, b.metrics, "router_manager_polls_total", "source", "db"); polls != 0 {
		t.Errorf("опросов PollCommand = %v, want 0: в режиме watch флот не опрашивает", polls)
	}
	t.Logf("потоков у первого экземпляра %d, у второго %d (вызовов флота)", fleet.pool.servedBy(a.Addr()), fleet.pool.servedBy(b.Addr()))
}
