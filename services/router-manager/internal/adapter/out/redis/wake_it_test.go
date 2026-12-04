//go:build integration

package redis

import (
	"context"
	"log/slog"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// startWake запускает приём сигналов экземпляра (одна подписка на канал) и останавливает его при завершении теста.
func startWake(t *testing.T, c *goredis.Client) *Wake {
	t.Helper()
	w := NewWake(c, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("Run не завершился за 5 с после отмены")
		}
	})
	return w
}

// notifyUntil публикует сигнал раз в 100 мс, пока он не придёт или не истечёт срок: подписка на канал
// оформляется асинхронно, и публикация до неё теряется (так и задумано, ADR-0028).
func notifyUntil(t *testing.T, w *Wake, routerID string, ch <-chan struct{}, limit time.Duration) bool {
	t.Helper()
	deadline := time.After(limit)
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		_ = w.Notify(ctx, routerID) // во время паузы ошибка ожидаема
		cancel()
		select {
		case <-ch:
			return true
		case <-deadline:
			return false
		case <-tick.C:
		}
	}
}

func TestWakeNotifyDeliversToSubscribedRouterOnly(t *testing.T) {
	p := startPlatform(t)
	c := p.productionClient(t)
	warm(t, c)
	w := startWake(t, c)
	a, cancelA := w.Subscribe("router-a")
	b, cancelB := w.Subscribe("router-b")
	defer cancelA()
	defer cancelB()

	if !notifyUntil(t, w, "router-a", a, 10*time.Second) {
		t.Fatal("сигнал роутеру router-a не пришёл за 10 с")
	}
	select {
	case <-b:
		t.Fatal("сигнал для router-a пришёл потоку router-b")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestWakeSignalReachesEveryInstance(t *testing.T) {
	p := startPlatform(t)
	c1, c2 := p.productionClient(t), p.productionClient(t)
	warm(t, c1)
	warm(t, c2)
	w1, w2 := startWake(t, c1), startWake(t, c2)
	s1, cancel1 := w1.Subscribe("router-a")
	s2, cancel2 := w2.Subscribe("router-a")
	defer cancel1()
	defer cancel2()

	// Команду создал первый экземпляр, поток роутера открыт на втором.
	if !notifyUntil(t, w1, "router-a", s2, 10*time.Second) {
		t.Fatal("сигнал не дошёл до второго экземпляра за 10 с")
	}
	select {
	case <-s1:
	case <-time.After(2 * time.Second):
		t.Fatal("сигнал не дошёл до первого экземпляра")
	}
}

func TestWakePublishWithoutSubscribersIsLost(t *testing.T) {
	p := startPlatform(t)
	c := p.productionClient(t)
	warm(t, c)

	// Подписчика ещё нет: Pub/Sub не хранит сообщений, команду вернёт только резервная проверка базы.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := NewWake(c, nil).Notify(ctx, "router-a"); err != nil {
		t.Fatalf("Notify без подписчиков: %v", err)
	}

	w := startWake(t, c)
	ch, cancelSub := w.Subscribe("router-a")
	defer cancelSub()
	select {
	case <-ch:
		t.Fatal("сообщение, опубликованное до подписки, пришло подписчику")
	case <-time.After(time.Second):
	}
	if !notifyUntil(t, w, "router-a", ch, 10*time.Second) {
		t.Fatal("после подписки сигнал не приходит")
	}
}

func TestWakeResubscribesAfterRedisPause(t *testing.T) {
	p := startPlatform(t)
	c := p.productionClient(t)
	warm(t, c)
	w := startWake(t, c)
	ch, cancelSub := w.Subscribe("router-a")
	defer cancelSub()
	if !notifyUntil(t, w, "router-a", ch, 10*time.Second) {
		t.Fatal("до паузы сигнал не приходит")
	}

	p.pause(t)
	time.Sleep(3 * time.Second) // дольше интервала проверки соединения подписки
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	if err := w.Notify(ctx, "router-a"); err == nil {
		t.Error("Notify при паузе Redis вернул nil, want ошибку")
	}
	cancel()

	p.unpause(t)
	// Команда Notify, отправленная в паузу, может выполниться после unpause: пустой канал перед проверкой.
	time.Sleep(500 * time.Millisecond)
	for len(ch) > 0 {
		<-ch
	}
	if !notifyUntil(t, w, "router-a", ch, 30*time.Second) {
		t.Fatal("после паузы Redis сигнал не приходит за 30 с: подписка не восстановилась")
	}
}

// Разрыв подписки: пока приём сигналов экземпляра остановлен, сообщения Pub/Sub пропадают и после восстановления подписки
// не приходят (ADR-0028: команду в этом окне возвращает только резервная проверка базы); новые сигналы приходят.
func TestWakeSignalPublishedWhileSubscriptionIsDownIsLost(t *testing.T) {
	p := startPlatform(t)
	c := p.productionClient(t)
	warm(t, c)

	first := NewWake(c, slog.New(slog.DiscardHandler))
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { first.Run(ctx); close(done) }()
	ch, cancelSub := first.Subscribe("router-a")
	if !notifyUntil(t, first, "router-a", ch, 10*time.Second) {
		t.Fatal("до разрыва сигнал не приходит")
	}
	cancelSub()
	stop()
	select {
	case <-done: // подписка на канал закрыта: начался разрыв
	case <-time.After(5 * time.Second):
		t.Fatal("Run не завершился за 5 с после отмены")
	}

	pubCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := NewWake(c, nil).Notify(pubCtx, "router-a"); err != nil {
		t.Fatalf("Notify при закрытой подписке: %v", err)
	}

	second := startWake(t, c)
	ch2, cancelSub2 := second.Subscribe("router-a")
	defer cancelSub2()
	select {
	case <-ch2:
		t.Fatal("сигнал, опубликованный при закрытой подписке, пришёл после её восстановления")
	case <-time.After(time.Second):
	}
	if !notifyUntil(t, second, "router-a", ch2, 10*time.Second) {
		t.Fatal("после восстановления подписки новый сигнал не приходит")
	}
}
