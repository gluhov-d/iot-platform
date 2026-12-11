package port

import "context"

// WakeNotifier — сигнал «у роутера появилась команда» (Redis Pub/Sub, ADR-0028). Вызывается после фиксации
// команды в хранилище. Ошибка сигнала не меняет ответ администратору: поток проверит базу по резервному таймеру.
type WakeNotifier interface {
	// Notify публикует router_id в общий канал; подписчики всех экземпляров получают его.
	Notify(ctx context.Context, routerID string) error
}

// Wakeups — приём сигналов потоками роутеров внутри экземпляра. Одна подписка на экземпляр, рассылка по router_id.
type Wakeups interface {
	// Subscribe регистрирует поток роутера. В канал приходит сигнал «проверь базу»; сигналы одного роутера,
	// не прочитанные до следующего, сливаются в один. cancel снимает регистрацию и безопасно вызывается повторно.
	Subscribe(routerID string) (signals <-chan struct{}, cancel func())
}

// WatchTrigger — что заставило поток проверить базу (метка router_manager_watch_deliveries_total{trigger}).
type WatchTrigger string

const (
	// TriggerInitial — проверка при открытии потока.
	TriggerInitial WatchTrigger = "initial"
	// TriggerNotify — сигнал Pub/Sub.
	TriggerNotify WatchTrigger = "notify"
	// TriggerFallback — резервная проверка по таймеру без сигнала.
	TriggerFallback WatchTrigger = "fallback"
)

// WatchMetrics — метрики потоковой выдачи. Без меток router_id и command_id.
type WatchMetrics interface {
	// WatchDelivery — router_manager_watch_deliveries_total{trigger}: команда выдана потоку.
	WatchDelivery(trigger WatchTrigger)
}
