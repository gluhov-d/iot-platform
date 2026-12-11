//go:build integration

package it

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/gluhov-d/iot-platform/services/router-manager/emulator"
	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
)

// Два экземпляра на общих PostgreSQL и Redis (FR-009, FR-016, SC-003): команда выдаётся роутеру ровно один раз,
// итоговый статус записан по каждой команде, остановка одного экземпляра посреди прогона не теряет команды.

const (
	twoRouters   = 50
	twoCommands  = 1000
	twoWorkers   = 16
	twoWaitTotal = 2 * time.Minute
)

// TestTwoInstancesIssueOnce: 50 роутеров, 1000 команд, два экземпляра — каждая команда выдана роутеру один раз, итог SUCCESS.
// Во втором подтесте один экземпляр останавливается, когда прогон идёт; оставшиеся команды доходят через второй.
func TestTwoInstancesIssueOnce(t *testing.T) {
	t.Run("both_instances_run", func(t *testing.T) {
		runTwoInstances(t, "t30a-", false)
	})
	t.Run("stop_one_mid_run", func(t *testing.T) {
		runTwoInstances(t, "t30b-", true)
	})
}

func runTwoInstances(t *testing.T, prefix string, stopMid bool) {
	// Свой префикс на каждый запуск: база общая для пакета, и повторный запуск (-count) не должен видеть чужие строки.
	prefix = fmt.Sprintf("%s%d-", prefix, time.Now().UnixNano()%1_000_000)
	a := startInstance(t, instanceOpts{})
	b := startInstance(t, instanceOpts{})
	rec := newRecorder()
	set := emulator.Settings{CallTimeout: 5 * time.Second,
		Routers:      twoRouters,
		Prefix:       prefix,
		PollInterval: 50 * time.Millisecond,
		Seed:         3,
	}
	fleet := startMultiFleet(t, []string{a.Addr(), b.Addr()}, set, rec)

	tok := consumerToken(t)
	clients := []routerv1.RouterAdminServiceClient{dialAdmin(t, a.Addr()), dialAdmin(t, b.Addr())}

	// Команды создаются параллельно через оба экземпляра; каждая — свой request_id.
	ids := make([]string, twoCommands)
	errs := make(chan error, twoCommands)
	jobs := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < twoWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				ctx, cancel := context.WithTimeout(withToken(context.Background(), tok), 10*time.Second)
				resp, err := clients[i%2].CreateCommand(ctx, createReq(fmt.Sprintf("%s%d", prefix, i%twoRouters+1)))
				cancel()
				if err != nil {
					errs <- fmt.Errorf("команда %d: %w", i, err)
					continue
				}
				if !resp.GetCreated() {
					errs <- fmt.Errorf("команда %d: created = false", i)
					continue
				}
				ids[i] = resp.GetCommand().GetCommandId()
			}
		}()
	}
	for i := 0; i < twoCommands; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if t.Failed() {
		t.FailNow()
	}
	if n := distinct(ids); n != twoCommands {
		t.Fatalf("различных идентификаторов команд = %d, ожидалось %d", n, twoCommands)
	}

	if stopMid {
		// Остановка посреди прогона: часть команд уже выдана и выполнена, часть ещё ждёт выдачи или ответа.
		waitFor(t, twoWaitTotal, "часть команд выполнена", func() bool {
			return dbCount(t, `SELECT count(*) FROM router_commands WHERE router_id LIKE $1 AND status = 'SUCCESS'`, prefix+"%") >= 300
		})
		done := dbCount(t, `SELECT count(*) FROM router_commands WHERE router_id LIKE $1 AND status = 'SUCCESS'`, prefix+"%")
		t.Logf("остановка первого экземпляра: итогов SUCCESS к этому моменту = %d из %d", done, twoCommands)
		a.Stop()
		fleet.pool.drop(a.Addr())
	}

	waitFor(t, twoWaitTotal, fmt.Sprintf("%d итоговых статусов SUCCESS", twoCommands), func() bool {
		return dbCount(t, `SELECT count(*) FROM router_commands WHERE router_id LIKE $1 AND status = 'SUCCESS'`, prefix+"%") == twoCommands
	})

	// Выдача: каждая команда пришла роутеру ровно один раз, посторонних команд в журнале нет.
	want := map[string]bool{}
	for _, id := range ids {
		want[id] = true
	}
	counts := rec.snapshot()
	for _, id := range ids {
		if counts[id] != 1 {
			t.Errorf("команда %s выдана %d раз, ожидалось 1", id, counts[id])
		}
	}
	for id := range counts {
		if !want[id] {
			t.Errorf("выдана неизвестная команда %s", id)
		}
	}
	if len(counts) != twoCommands {
		t.Errorf("выдано различных команд = %d, ожидалось %d", len(counts), twoCommands)
	}

	// Итоги в базе: по одной строке на команду, все SUCCESS, без FAILED и незавершённых.
	if n := dbCount(t, `SELECT count(*) FROM router_commands WHERE router_id LIKE $1`, prefix+"%"); n != twoCommands {
		t.Errorf("строк команд = %d, ожидалось %d", n, twoCommands)
	}
	if n := dbCount(t, `SELECT count(*) FROM router_commands WHERE router_id LIKE $1 AND status <> 'SUCCESS'`, prefix+"%"); n != 0 {
		t.Errorf("команд не в SUCCESS = %d, ожидалось 0", n)
	}

	t.Logf("вызовов флота: первый экземпляр %d, второй %d", fleet.pool.servedBy(a.Addr()), fleet.pool.servedBy(b.Addr()))
	fleet.pool.mu.Lock()
	t.Logf("повторов на другом экземпляре с новой подписью: %d", fleet.pool.resign)
	fleet.pool.mu.Unlock()
	// Флот обращался к обоим экземплярам (до остановки — оба; после — второй).
	if fleet.pool.servedBy(b.Addr()) == 0 {
		t.Errorf("флот ни разу не обратился ко второму экземпляру")
	}
	if !stopMid && fleet.pool.servedBy(a.Addr()) == 0 {
		t.Errorf("флот ни разу не обратился к первому экземпляру")
	}
}

// distinct — число различных непустых строк.
func distinct(ids []string) int {
	seen := map[string]bool{}
	for _, id := range ids {
		if id != "" {
			seen[id] = true
		}
	}
	return len(seen)
}
