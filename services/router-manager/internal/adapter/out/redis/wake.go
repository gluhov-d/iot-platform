package redis

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	gr "github.com/redis/go-redis/v9"
)

// WakeChannel — канал Pub/Sub сигналов «у роутера появилась команда»; сообщение — router_id (ADR-0028, R28).
const WakeChannel = "router:cmd:wake:v1"

// Проверка живости подписки: разорванное соединение (пауза Redis, смена мастера) обнаруживается за интервал,
// после чего go-redis подключается заново и подписывается на канал сам.
const (
	wakeHealthCheckInterval = 2 * time.Second
	wakePingTimeout         = time.Second
)

// PubSubClient — публикация и подписка Redis: подходят *redis.Client и FailoverClient.
type PubSubClient interface {
	Publish(ctx context.Context, channel string, message any) *gr.IntCmd
	Subscribe(ctx context.Context, channels ...string) *gr.PubSub
}

// Wake реализует port.WakeNotifier и port.Wakeups поверх Redis Pub/Sub: одна подписка на экземпляр (Run),
// рассылка полученных сигналов потокам роутеров этого экземпляра по router_id.
type Wake struct {
	client PubSubClient
	logger *slog.Logger

	mu      sync.Mutex
	streams map[string]map[chan struct{}]struct{} // router_id → каналы потоков
}

// NewWake создаёт адаптер. logger может быть nil.
func NewWake(client PubSubClient, logger *slog.Logger) *Wake {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Wake{client: client, logger: logger, streams: map[string]map[chan struct{}]struct{}{}}
}

// Notify публикует router_id в общий канал. Подписчики есть у каждого экземпляра; сообщение при разрыве подписки
// и без подписчиков не доставляется — команду тогда вернёт резервная проверка базы потоком.
func (w *Wake) Notify(ctx context.Context, routerID string) error {
	if err := w.client.Publish(ctx, WakeChannel, routerID).Err(); err != nil {
		return fmt.Errorf("redis: сигнал роутеру: %w", err)
	}
	return nil
}

// Subscribe регистрирует поток роутера. Сигналы, не прочитанные до следующего, сливаются в один.
func (w *Wake) Subscribe(routerID string) (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	w.mu.Lock()
	set := w.streams[routerID]
	if set == nil {
		set = map[chan struct{}]struct{}{}
		w.streams[routerID] = set
	}
	set[ch] = struct{}{}
	w.mu.Unlock()

	var once sync.Once
	return ch, func() {
		once.Do(func() {
			w.mu.Lock()
			defer w.mu.Unlock()
			delete(w.streams[routerID], ch)
			if len(w.streams[routerID]) == 0 {
				delete(w.streams, routerID)
			}
		})
	}
}

// Run держит единственную подписку экземпляра на WakeChannel и рассылает сигналы потокам, пока ctx не отменён.
// Redis недоступен при старте или во время работы — подписка восстанавливается клиентом, потоки в это время
// работают по резервной проверке.
func (w *Wake) Run(ctx context.Context) {
	ps := w.client.Subscribe(ctx, WakeChannel)
	defer func() { _ = ps.Close() }()
	msgs := ps.Channel(
		gr.WithChannelHealthCheckInterval(wakeHealthCheckInterval),
		gr.WithChannelPingTimeout(wakePingTimeout),
	)
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-msgs:
			if !ok {
				w.logger.WarnContext(ctx, "подписка на сигналы закрыта")
				return
			}
			w.dispatch(msg.Payload)
		}
	}
}

// dispatch будит потоки роутера; не блокируется на потоке, который не успел прочитать прежний сигнал.
func (w *Wake) dispatch(routerID string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for ch := range w.streams[routerID] {
		select {
		case ch <- struct{}{}:
		default: // сигнал уже ждёт чтения — этого достаточно
		}
	}
}
