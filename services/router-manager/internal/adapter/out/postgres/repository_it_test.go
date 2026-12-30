//go:build integration

package postgres

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/port"
)

// T019: выдача, зависшие, ответ, создание, outbox событий, резерв подписи, снимок — на настоящем PostgreSQL.

// TestIssueNextOnceAcrossTwoPools — R1: два пула по 16 горутин выдают 500 команд 50 роутеров ровно по разу.
func TestIssueNextOnceAcrossTwoPools(t *testing.T) {
	env := startPG(t)
	ctx := context.Background()
	seed := NewRepository(env.servicePool(t))

	const routers, perRouter = 50, 10
	for r := 0; r < routers; r++ {
		for i := 0; i < perRouter; i++ {
			if _, created, err := seed.Create(ctx, newPending(t, routerID(r), fmt.Sprintf("req-%d", i))); err != nil || !created {
				t.Fatalf("создание: created %v, err %v", created, err)
			}
		}
	}

	repos := []*Repository{NewRepository(env.servicePool(t)), NewRepository(env.servicePool(t))}
	issued := newIDCounter()
	var total atomic.Int64
	errc := make(chan error, 64)
	var wg sync.WaitGroup
	deadline := deadlineFor()
	for _, repo := range repos {
		for g := 0; g < 16; g++ {
			wg.Add(1)
			go func(repo *Repository, g int) {
				defer wg.Done()
				for total.Load() < routers*perRouter && time.Now().Before(deadline) {
					for k := 0; k < routers; k++ {
						cmd, _, err := repo.IssueNext(ctx, routerID((g+k)%routers))
						if err != nil {
							errc <- err
							return
						}
						if cmd != nil {
							issued.add(cmd.ID)
							total.Add(1)
						}
					}
				}
			}(repo, g)
		}
	}
	wg.Wait()
	close(errc)
	for err := range errc {
		t.Fatalf("выдача: %v", err)
	}

	issued.check(t, "выдача", routers*perRouter)
	counts, err := seed.StatusCounts(ctx)
	if err != nil {
		t.Fatalf("снимок: %v", err)
	}
	if counts[model.StatusSent] != routers*perRouter || counts[model.StatusNew] != 0 {
		t.Fatalf("статусы после выдачи = %v, want SENT %d и без NEW", counts, routers*perRouter)
	}
}

// TestFailStuckOnceAcrossTwoPools — R2 и R25: 100 зависших переводятся по одному разу, у каждой ровно одно событие;
// публикация из двух пулов подтверждает каждое событие один раз.
func TestFailStuckOnceAcrossTwoPools(t *testing.T) {
	env := startPG(t)
	ctx := context.Background()
	seed := NewRepository(env.servicePool(t))

	const stuckN = 100
	for r := 0; r < 10; r++ {
		for i := 0; i < 10; i++ {
			if _, _, err := seed.Create(ctx, newPending(t, routerID(r), fmt.Sprintf("req-%d", i))); err != nil {
				t.Fatalf("создание: %v", err)
			}
		}
		for i := 0; i < 10; i++ {
			if cmd, _, err := seed.IssueNext(ctx, routerID(r)); err != nil || cmd == nil {
				t.Fatalf("выдача: cmd %v, err %v", cmd, err)
			}
		}
	}
	// Срок выдачи — час назад: все 100 старше ROUTER_COMMAND_SENT_TIMEOUT.
	if _, err := env.super.Exec(ctx, "UPDATE router_commands SET sent_at = now() - interval '1 hour' WHERE status = 'SENT'"); err != nil {
		t.Fatalf("сдвиг sent_at: %v", err)
	}

	repos := []*Repository{NewRepository(env.servicePool(t)), NewRepository(env.servicePool(t))}
	stuck := newIDCounter()
	var total atomic.Int64
	errc := make(chan error, 64)
	var wg sync.WaitGroup
	deadline := deadlineFor()
	for _, repo := range repos {
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func(repo *Repository) {
				defer wg.Done()
				for total.Load() < stuckN && time.Now().Before(deadline) {
					rows, err := repo.FailStuck(ctx, 10*time.Minute, 7)
					if err != nil {
						errc <- err
						return
					}
					for _, r := range rows {
						if r.RouterID == "" || r.SentAt.IsZero() {
							errc <- fmt.Errorf("неполная строка зависшей команды: %+v", r)
							return
						}
						stuck.add(r.CommandID)
						total.Add(1)
					}
				}
			}(repo)
		}
	}
	wg.Wait()
	close(errc)
	for err := range errc {
		t.Fatalf("проход зависших: %v", err)
	}
	stuck.check(t, "проход зависших", stuckN)

	if n := env.count(t, "SELECT count(*) FROM router_commands WHERE status = 'FAILED' AND failure_reason = 'TIMEOUT'"); n != stuckN {
		t.Fatalf("FAILED TIMEOUT = %d, want %d", n, stuckN)
	}
	// R25: одна строка события на команду.
	if n := env.count(t, "SELECT count(*) FROM (SELECT command_id FROM router_command_events GROUP BY command_id HAVING count(*) <> 1) x"); n != 0 {
		t.Fatalf("команд с числом событий не 1: %d", n)
	}
	if n := env.count(t, "SELECT count(*) FROM router_command_events WHERE event_type = 'COMMAND_STUCK' AND published_at IS NULL"); n != stuckN {
		t.Fatalf("неотправленных событий = %d, want %d", n, stuckN)
	}

	// Публикация из двух пулов: каждое событие подтверждено один раз.
	events := []*EventStore{NewEventStore(env.servicePool(t)), NewEventStore(env.servicePool(t))}
	delivered := newIDCounter()
	var confirmed atomic.Int64
	pubErr := make(chan error, 64)
	var pwg sync.WaitGroup
	deliver := func(_ context.Context, evs []model.Event) error {
		for _, ev := range evs {
			if ev.Type != model.EventCommandStuck || ev.RouterID == "" || ev.CommandType != model.TypeReboot {
				return fmt.Errorf("событие с неверными полями: %+v", ev)
			}
			delivered.add(ev.ID)
		}
		return nil
	}
	for _, es := range events {
		for g := 0; g < 8; g++ {
			pwg.Add(1)
			go func(es *EventStore) {
				defer pwg.Done()
				for confirmed.Load() < stuckN && time.Now().Before(deadline) {
					n, err := es.PublishPending(ctx, 10, deliver)
					if err != nil {
						pubErr <- err
						return
					}
					confirmed.Add(int64(n))
				}
			}(es)
		}
	}
	pwg.Wait()
	close(pubErr)
	for err := range pubErr {
		t.Fatalf("публикация: %v", err)
	}
	delivered.check(t, "публикация событий", stuckN)
	if pending, err := events[0].PendingEvents(ctx); err != nil || pending != 0 {
		t.Fatalf("PendingEvents = %d, %v; want 0", pending, err)
	}
}

// TestPublishDeliverErrorKeepsEventPending — R25: запись лога прошла, deliver вернул ошибку → откат,
// событие снова в выборке и уходит при следующей публикации.
func TestPublishDeliverErrorKeepsEventPending(t *testing.T) {
	env := startPG(t)
	ctx := context.Background()
	pool := env.servicePool(t)
	repo := NewRepository(pool)
	events := NewEventStore(pool)

	cmd := newPending(t, "r-rollback", "req-1")
	if _, _, err := repo.Create(ctx, cmd); err != nil {
		t.Fatalf("создание: %v", err)
	}
	if _, _, err := repo.IssueNext(ctx, "r-rollback"); err != nil {
		t.Fatalf("выдача: %v", err)
	}
	if _, err := env.super.Exec(ctx, "UPDATE router_commands SET sent_at = now() - interval '1 hour' WHERE status = 'SENT'"); err != nil {
		t.Fatalf("сдвиг sent_at: %v", err)
	}
	if rows, err := repo.FailStuck(ctx, time.Minute, 10); err != nil || len(rows) != 1 {
		t.Fatalf("FailStuck = %v, %v; want одна команда", rows, err)
	}

	var written []string
	failing := func(_ context.Context, evs []model.Event) error {
		for _, ev := range evs {
			written = append(written, ev.ID) // строка лога записана
		}
		return errors.New("лог недоступен")
	}
	if n, err := events.PublishPending(ctx, 10, failing); err == nil || n != 0 {
		t.Fatalf("PublishPending с ошибкой deliver = %d, %v; want 0 и ошибку", n, err)
	}
	if len(written) != 1 {
		t.Fatalf("записано в лог %d событий, want 1", len(written))
	}
	if pending, err := events.PendingEvents(ctx); err != nil || pending != 1 {
		t.Fatalf("после отката PendingEvents = %d, %v; want 1", pending, err)
	}

	var again []string
	ok := func(_ context.Context, evs []model.Event) error {
		for _, ev := range evs {
			again = append(again, ev.ID)
		}
		return nil
	}
	if n, err := events.PublishPending(ctx, 10, ok); err != nil || n != 1 {
		t.Fatalf("повторная публикация = %d, %v; want 1", n, err)
	}
	if len(again) != 1 || again[0] != written[0] {
		t.Fatalf("повторно отправлено %v, want то же событие %v", again, written)
	}
	if pending, _ := events.PendingEvents(ctx); pending != 0 {
		t.Fatalf("PendingEvents после подтверждения = %d, want 0", pending)
	}
}

// TestCreateSameRequestIsOneRow — параллельное создание с тем же request_id: одна строка, один created = true.
func TestCreateSameRequestIsOneRow(t *testing.T) {
	env := startPG(t)
	ctx := context.Background()
	repos := []*Repository{NewRepository(env.servicePool(t)), NewRepository(env.servicePool(t))}

	type result struct {
		saved   model.Command
		created bool
		err     error
	}
	results := make(chan result, 32)
	var wg sync.WaitGroup
	for _, repo := range repos {
		for g := 0; g < 16; g++ {
			wg.Add(1)
			go func(repo *Repository) {
				defer wg.Done()
				saved, created, err := repo.Create(ctx, newPending(t, "r-same", "req-x"))
				results <- result{saved, created, err}
			}(repo)
		}
	}
	wg.Wait()
	close(results)

	createdN := 0
	var firstID string
	for r := range results {
		if r.err != nil {
			t.Fatalf("создание: %v", r.err)
		}
		if r.created {
			createdN++
		}
		if firstID == "" {
			firstID = r.saved.ID
		}
		if r.saved.ID != firstID || r.saved.Status != model.StatusNew {
			t.Fatalf("ответ = %s %s, want одна команда %s в NEW", r.saved.ID, r.saved.Status, firstID)
		}
	}
	if createdN != 1 {
		t.Fatalf("created = true %d раз, want 1", createdN)
	}
	if n := env.count(t, "SELECT count(*) FROM router_commands WHERE router_id = 'r-same' AND request_id = 'req-x'"); n != 1 {
		t.Fatalf("строк = %d, want 1", n)
	}
}

// TestCreateRepeatReturnsCurrentStatus — повтор с тем же request_id: created = false и текущий статус (после выдачи SENT).
func TestCreateRepeatReturnsCurrentStatus(t *testing.T) {
	env := startPG(t)
	ctx := context.Background()
	repo := NewRepository(env.servicePool(t))

	first, created, err := repo.Create(ctx, newPending(t, "r-rep-create", "req-1"))
	if err != nil || !created {
		t.Fatalf("первое создание: created %v, err %v", created, err)
	}
	again, created, err := repo.Create(ctx, newPending(t, "r-rep-create", "req-1"))
	if err != nil || created || again.ID != first.ID || again.Status != model.StatusNew {
		t.Fatalf("повтор до выдачи = %+v, created %v, err %v; want %s NEW, created false", again, created, err, first.ID)
	}
	if _, _, err := repo.IssueNext(ctx, "r-rep-create"); err != nil {
		t.Fatalf("выдача: %v", err)
	}
	again, created, err = repo.Create(ctx, newPending(t, "r-rep-create", "req-1"))
	if err != nil || created || again.ID != first.ID || again.Status != model.StatusSent {
		t.Fatalf("повтор после выдачи = %+v, created %v, err %v; want %s SENT", again, created, err, first.ID)
	}
	if n := env.count(t, "SELECT count(*) FROM router_commands WHERE router_id = 'r-rep-create'"); n != 1 {
		t.Fatalf("строк = %d, want 1", n)
	}
}

// TestFindByRequestIDAndCancel — сверка по ключу и идемпотентная отмена NEW на PostgreSQL.
func TestFindByRequestIDAndCancel(t *testing.T) {
	env := startPG(t)
	ctx := context.Background()
	repo := NewRepository(env.servicePool(t))
	created, ok, err := repo.Create(ctx, newPending(t, "r-cancel", "req-cancel"))
	if err != nil || !ok {
		t.Fatalf("Create = %+v, created %v, err %v", created, ok, err)
	}
	found, err := repo.FindByRequestID(ctx, "r-cancel", "req-cancel")
	if err != nil || found.ID != created.ID || found.Status != model.StatusNew {
		t.Fatalf("FindByRequestID = %+v, %v", found, err)
	}
	cancelled, err := repo.Cancel(ctx, created.ID)
	if err != nil || cancelled.Status != model.StatusCancelled || !cancelled.SentAt.IsZero() || cancelled.FinishedAt.IsZero() {
		t.Fatalf("Cancel = %+v, %v", cancelled, err)
	}
	again, err := repo.Cancel(ctx, created.ID)
	if err != nil || again.ID != created.ID || again.Status != model.StatusCancelled {
		t.Fatalf("повтор Cancel = %+v, %v", again, err)
	}
	if _, err := repo.Cancel(ctx, "0190f0a2-7c1e-7d4a-9b3e-5f6a7b8c9d0e"); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("Cancel unknown = %v, want ErrNotFound", err)
	}
}

func TestCancelAfterIssueReturnsAlreadyIssued(t *testing.T) {
	env := startPG(t)
	ctx := context.Background()
	repo := NewRepository(env.servicePool(t))
	created, _, err := repo.Create(ctx, newPending(t, "r-cancel-issued", "req-cancel"))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if got, _, err := repo.IssueNext(ctx, "r-cancel-issued"); err != nil || got == nil || got.ID != created.ID {
		t.Fatalf("IssueNext = %+v, %v", got, err)
	}
	if _, err := repo.Cancel(ctx, created.ID); !errors.Is(err, model.ErrAlreadyIssued) {
		t.Fatalf("Cancel issued = %v, want ErrAlreadyIssued", err)
	}
}

// TestReportAppliesOnceAndRejectsRepeats — R3: повтор, ответ после итога и ответ в NEW не меняют запись.
func TestReportAppliesOnceAndRejectsRepeats(t *testing.T) {
	env := startPG(t)
	ctx := context.Background()
	repo := NewRepository(env.servicePool(t))

	ok := newPending(t, "r-rep", "req-ok")
	if _, _, err := repo.Create(ctx, ok); err != nil {
		t.Fatalf("создание: %v", err)
	}
	notIssued := newPending(t, "r-rep", "req-new")
	if _, _, err := repo.Create(ctx, notIssued); err != nil {
		t.Fatalf("создание: %v", err)
	}
	issued, _, err := repo.IssueNext(ctx, "r-rep")
	if err != nil || issued == nil || issued.ID != ok.ID {
		t.Fatalf("выдача = %+v, %v; want %s", issued, err, ok.ID)
	}

	applied, cur, err := repo.Report(ctx, "r-rep", ok.ID, model.Command{Status: model.StatusSuccess, ResultMessage: "готово"})
	if err != nil || !applied {
		t.Fatalf("первый ответ = applied %v, err %v; want applied", applied, err)
	}
	if cur.Status != model.StatusSuccess || cur.ResultMessage != "готово" || cur.SentAt.IsZero() || cur.FinishedAt.IsZero() || cur.FailureReason != "" {
		t.Fatalf("запись после ответа = %+v", cur)
	}

	for i, next := range []model.Command{
		{Status: model.StatusFailed, FailureReason: model.FailureRouterFailed, ResultMessage: "второй"},
		{Status: model.StatusSuccess, ResultMessage: "третий"},
	} {
		applied, cur, err := repo.Report(ctx, "r-rep", ok.ID, next)
		if err != nil || applied {
			t.Fatalf("повтор %d = applied %v, err %v; want applied=false", i+1, applied, err)
		}
		if cur.Status != model.StatusSuccess || cur.ResultMessage != "готово" {
			t.Fatalf("повтор %d изменил итог: %+v", i+1, cur)
		}
	}

	if applied, cur, err := repo.Report(ctx, "r-rep", notIssued.ID, model.Command{Status: model.StatusSuccess}); err != nil || applied || cur.Status != model.StatusNew {
		t.Fatalf("ответ на NEW = applied %v, status %s, err %v; want без записи, NEW", applied, cur.Status, err)
	}
	if _, _, err := repo.Report(ctx, "r-other", ok.ID, model.Command{Status: model.StatusSuccess}); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("чужой роутер = %v, want ErrNotFound", err)
	}
	if _, _, err := repo.Report(ctx, "r-rep", "0190f0a2-7c1e-7d4a-9b3e-5f6a7b8c9d0e", model.Command{Status: model.StatusSuccess}); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("неизвестная команда = %v, want ErrNotFound", err)
	}

	// FAILED с причиной ROUTER_FAILED сохраняет причину.
	fail := newPending(t, "r-fail", "req-fail")
	if _, _, err := repo.Create(ctx, fail); err != nil {
		t.Fatalf("создание: %v", err)
	}
	if cmd, _, err := repo.IssueNext(ctx, "r-fail"); err != nil || cmd == nil || cmd.ID != fail.ID {
		t.Fatalf("выдача = %+v, %v; want %s", cmd, err, fail.ID)
	}
	applied, cur, err = repo.Report(ctx, "r-fail", fail.ID, model.Command{Status: model.StatusFailed, FailureReason: model.FailureRouterFailed, ResultMessage: "нет места"})
	if err != nil || !applied || cur.Status != model.StatusFailed || cur.FailureReason != model.FailureRouterFailed {
		t.Fatalf("ответ FAILED = applied %v, %+v, err %v", applied, cur, err)
	}
}

// TestMorePendingFlag — more_pending: признак «есть ещё NEW» у каждой выдачи; пустая выдача — nil.
func TestMorePendingFlag(t *testing.T) {
	env := startPG(t)
	ctx := context.Background()
	repo := NewRepository(env.servicePool(t))
	var created []string
	for i := 0; i < 3; i++ {
		saved, _, err := repo.Create(ctx, newPending(t, "r-more", fmt.Sprintf("req-%d", i)))
		if err != nil {
			t.Fatalf("создание: %v", err)
		}
		created = append(created, saved.ID)
	}
	// Выдача — по порядку создания (FR-006: самая старая NEW), и у первых двух есть ещё NEW.
	for i, want := range []bool{true, true, false} {
		cmd, more, err := repo.IssueNext(ctx, "r-more")
		if err != nil || cmd == nil || more != want {
			t.Fatalf("выдача %d = cmd %v, more %v, err %v; want more %v", i+1, cmd != nil, more, err, want)
		}
		if cmd.ID != created[i] {
			t.Fatalf("выдача %d вернула команду %s, ожидалась %s (порядок создания)", i+1, cmd.ID, created[i])
		}
	}
	if cmd, more, err := repo.IssueNext(ctx, "r-more"); err != nil || cmd != nil || more {
		t.Fatalf("пустая выдача = %v, %v, %v; want nil, false, nil", cmd, more, err)
	}
}

// TestStatusCountsSnapshot — «Снимок статусов» по группам статусов.
func TestStatusCountsSnapshot(t *testing.T) {
	env := startPG(t)
	ctx := context.Background()
	repo := NewRepository(env.servicePool(t))
	for i := 0; i < 5; i++ {
		if _, _, err := repo.Create(ctx, newPending(t, "r-snap", fmt.Sprintf("req-%d", i))); err != nil {
			t.Fatalf("создание: %v", err)
		}
	}
	first, _, _ := repo.IssueNext(ctx, "r-snap")
	second, _, _ := repo.IssueNext(ctx, "r-snap")
	if _, _, err := repo.Report(ctx, "r-snap", first.ID, model.Command{Status: model.StatusSuccess}); err != nil {
		t.Fatalf("ответ: %v", err)
	}
	if _, _, err := repo.Report(ctx, "r-snap", second.ID, model.Command{Status: model.StatusFailed, FailureReason: model.FailureRouterFailed}); err != nil {
		t.Fatalf("ответ: %v", err)
	}
	counts, err := repo.StatusCounts(ctx)
	if err != nil {
		t.Fatalf("снимок: %v", err)
	}
	want := map[model.Status]int64{model.StatusNew: 3, model.StatusSuccess: 1, model.StatusFailed: 1}
	for s, n := range want {
		if counts[s] != n {
			t.Fatalf("снимок = %v, want %v", counts, want)
		}
	}
	if counts[model.StatusSent] != 0 {
		t.Fatalf("SENT = %d, want 0", counts[model.StatusSent])
	}
}

// TestReplayReservationAcrossPools — резерв одноразовости: первая вставка впервые, та же подпись из другого пула —
// повтор, истёкшая запись принимается заново.
func TestReplayReservationAcrossPools(t *testing.T) {
	env := startPG(t)
	ctx := context.Background()
	a := NewReplayStore(env.servicePool(t))
	b := NewReplayStore(env.servicePool(t))

	if ok, err := a.Remember(ctx, "r-1", "sig-1", time.Minute); err != nil || !ok {
		t.Fatalf("первая подпись = %v, %v; want впервые", ok, err)
	}
	if ok, err := b.Remember(ctx, "r-1", "sig-1", time.Minute); err != nil || ok {
		t.Fatalf("та же подпись из другого пула = %v, %v; want повтор", ok, err)
	}

	// Истечение сдвигаем суперпользователем: запись принимается заново.
	hash := sha256.Sum256([]byte("sig-1"))
	if _, err := env.super.Exec(ctx, "UPDATE router_auth_replay SET expires_at = now() - interval '1 second' WHERE router_id = 'r-1' AND sig_hash = $1", hash[:]); err != nil {
		t.Fatalf("сдвиг срока: %v", err)
	}
	if ok, err := b.Remember(ctx, "r-1", "sig-1", time.Minute); err != nil || !ok {
		t.Fatalf("истёкшая подпись = %v, %v; want принята заново", ok, err)
	}
	if ok, err := a.Remember(ctx, "r-1", "sig-1", time.Minute); err != nil || ok {
		t.Fatalf("после повторной приёмки = %v, %v; want повтор", ok, err)
	}
	if n := env.count(t, "SELECT count(*) FROM router_auth_replay WHERE router_id = 'r-1'"); n != 1 {
		t.Fatalf("строк подписи = %d, want 1 (хранится sha256, не сама подпись)", n)
	}
}

// TestPurgeRemovesOnlyExpiredInBatches — очистка удаляет только истёкшие записи, не больше пачки.
func TestPurgeRemovesOnlyExpiredInBatches(t *testing.T) {
	env := startPG(t)
	ctx := context.Background()
	store := NewReplayStore(env.servicePool(t))
	repo := NewRepository(env.servicePool(t))

	for i := 0; i < 5; i++ {
		if ok, err := store.Remember(ctx, "r-purge", fmt.Sprintf("old-%d", i), -time.Minute); err != nil || !ok {
			t.Fatalf("истёкшая запись %d: %v, %v", i, ok, err)
		}
	}
	for i := 0; i < 3; i++ {
		if ok, err := store.Remember(ctx, "r-purge", fmt.Sprintf("new-%d", i), time.Hour); err != nil || !ok {
			t.Fatalf("действующая запись %d: %v, %v", i, ok, err)
		}
	}
	for i, want := range []int64{3, 2, 0} {
		n, err := repo.PurgeExpiredReplays(ctx, 3)
		if err != nil || n != want {
			t.Fatalf("очистка %d = %d, %v; want %d", i+1, n, err, want)
		}
	}
	if n := env.count(t, "SELECT count(*) FROM router_auth_replay WHERE expires_at < now()"); n != 0 {
		t.Fatalf("истёкших осталось %d", n)
	}
	if n := env.count(t, "SELECT count(*) FROM router_auth_replay"); n != 3 {
		t.Fatalf("действующих записей = %d, want 3", n)
	}
}

// Порт храним в тесте для проверки соответствия интерфейсам домена.
var (
	_ port.CommandStore = (*Repository)(nil)
	_ port.StuckStore   = (*Repository)(nil)
	_ port.EventStore   = (*EventStore)(nil)
)
