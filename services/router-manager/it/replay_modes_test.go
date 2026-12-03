//go:build integration

package it

import (
	"testing"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

// T061 (FR-018, R27, ADR-0023 «дополнено 2026-12-03»): подпись, принятая экземпляром, у которого Redis недоступен,
// не проходит повторно ни на одном экземпляре. Сценарии ×5 с новой подписью на каждой итерации: окно гонки
// проявляется не всегда.
//
// На старом коде подтесты a), b), c) красные: повтор принимает экземпляр, у которого Redis исправен и который не
// видел записи PostgreSQL. Подтест d) — контроль на исправных Redis: повтор отклоняется уже сейчас.

const replayIterations = 5

func TestReplayConsistentAcrossInstances(t *testing.T) {
	// a) Redis оборван только у первого экземпляра A; B работает с исправным Redis. Подпись принята A через PostgreSQL.
	t.Run("redis_unreachable_for_first_instance", func(t *testing.T) {
		for i := 0; i < replayIterations; i++ {
			cut := &redisCut{}
			a := startInstance(t, instanceOpts{redisCut: cut})
			b := startInstance(t, instanceOpts{})
			cliA := p6cDialAgent(t, a.Addr())
			cliB := p6cDialAgent(t, b.Addr())
			cut.Cut()

			router := p6cRouterID("t61a")
			md := p6cSign(t, stk.keyring(), p6cPollMethod, router, routerauth.Body{})

			expectSignedAccepted(t, "экземпляром A при оборванном Redis", cliA, md)
			if n := dbCount(t, "SELECT count(*) FROM router_auth_replay WHERE router_id = $1", router); n < 1 {
				t.Errorf("итерация %d: подпись не записана в router_auth_replay (запись PostgreSQL не шла)", i)
			}
			if n := replayChecks(t, a.metrics, "redis", "error"); n < 1 {
				t.Errorf("итерация %d: у A нет ошибок Redis в метриках — обрыв не действует", i)
			}

			// Сразу, без ожидания: повтор той же подписи на B.
			expectReplayRefused(t, "экземпляром B", cliB, md)
			// И на A, у которого Redis по-прежнему оборван.
			expectReplayRefused(t, "экземпляром A", cliA, md)

			a.Stop()
			b.Stop()
		}
	})

	// b) Redis на общей паузе; A принимает подпись через PostgreSQL. B до этого не видел ни одной ошибки Redis.
	t.Run("redis_paused_then_restored", func(t *testing.T) {
		for i := 0; i < replayIterations; i++ {
			a := startInstance(t, instanceOpts{})
			b := startInstance(t, instanceOpts{})
			cliA := p6cDialAgent(t, a.Addr())
			cliB := p6cDialAgent(t, b.Addr())

			router := p6cRouterID("t61b")
			md := p6cSign(t, stk.keyring(), p6cPollMethod, router, routerauth.Body{})

			redisPause(t)
			expectSignedAccepted(t, "экземпляром A на паузе Redis", cliA, md)
			redisUnpause(t)
			waitRedisReady(t)

			expectReplayRefused(t, "экземпляром B после снятия паузы (B не видел ошибок Redis)", cliB, md)
			expectReplayRefused(t, "экземпляром A после снятия паузы", cliA, md)

			a.Stop()
			b.Stop()
		}
	})

	// c) A принял подпись при оборванном Redis, остановлен; новый экземпляр C запущен с исправным Redis.
	t.Run("restarted_instance", func(t *testing.T) {
		for i := 0; i < replayIterations; i++ {
			cut := &redisCut{}
			a := startInstance(t, instanceOpts{redisCut: cut})
			cliA := p6cDialAgent(t, a.Addr())
			cut.Cut()

			router := p6cRouterID("t61c")
			md := p6cSign(t, stk.keyring(), p6cPollMethod, router, routerauth.Body{})
			expectSignedAccepted(t, "экземпляром A при оборванном Redis", cliA, md)
			a.Stop()

			c := startInstance(t, instanceOpts{})
			cliC := p6cDialAgent(t, c.Addr())
			expectReplayRefused(t, "экземпляром C (запущен после A)", cliC, md)

			c.Stop()
		}
	})

	// d) Контроль: оба экземпляра с исправным Redis — повтор отклоняется (уже работает на старом коде).
	t.Run("both_instances_healthy_replay_rejected", func(t *testing.T) {
		for i := 0; i < replayIterations; i++ {
			a := startInstance(t, instanceOpts{})
			b := startInstance(t, instanceOpts{})
			cliA := p6cDialAgent(t, a.Addr())
			cliB := p6cDialAgent(t, b.Addr())

			router := p6cRouterID("t61d")
			md := p6cSign(t, stk.keyring(), p6cPollMethod, router, routerauth.Body{})
			expectSignedAccepted(t, "экземпляром A", cliA, md)
			expectReplayRefused(t, "экземпляром B", cliB, md)

			a.Stop()
			b.Stop()
		}
	})
}
