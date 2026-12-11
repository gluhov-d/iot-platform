package service

import (
	"context"
	"errors"
	"time"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/port"
)

// ErrWatchDisabled — потоковая выдача не настроена (WithWatch не вызывался или интервал резервной проверки не задан).
var ErrWatchDisabled = errors.New("потоковая выдача не настроена")

// WatchDeps — зависимости потоковой выдачи (ADR-0028); значения приходят из конфигурации.
type WatchDeps struct {
	// Wakeups — сигналы «у роутера появилась команда» (Redis Pub/Sub).
	Wakeups port.Wakeups
	// Metrics — router_manager_watch_deliveries_total{trigger}.
	Metrics port.WatchMetrics
	// FallbackInterval — ROUTER_WATCH_FALLBACK_INTERVAL: проверка базы без сигнала.
	FallbackInterval time.Duration
	// Notifier — сигнал потокам после фиксации команды (Create). nil — сигнал не отправляется.
	Notifier port.WakeNotifier
}

// WithWatch включает потоковую выдачу и возвращает тот же сервис.
func (s *CommandService) WithWatch(d WatchDeps) *CommandService {
	s.watch = &d
	return s
}

// Watch выдаёт команды роутера в send по мере появления, пока ctx не отменён. Выдача — тот же IssueNext, что у опроса:
// команда уходит ровно одному потоку. Проверка базы — при открытии, по сигналу и по резервному таймеру: сигнал
// Pub/Sub не доставляется при разрыве подписки, смене мастера Redis и без подписчиков, и тогда команду возвращает
// резерв. Отмена ctx — штатная остановка (nil). Ошибка send завершает поток: выданная и не доставленная команда
// остаётся SENT, дальше как у опроса — нет ответа, FAILED (TIMEOUT).
func (s *CommandService) Watch(ctx context.Context, routerID string, send func(model.Command) error) error {
	w := s.watch
	if w == nil || w.Wakeups == nil || w.Metrics == nil || w.FallbackInterval <= 0 {
		return ErrWatchDisabled
	}

	// Подписка раньше первой проверки базы: сигнал, пришедший между ними, не пропадёт до резерва.
	signals, cancel := w.Wakeups.Subscribe(routerID)
	defer cancel()
	ticker := time.NewTicker(w.FallbackInterval)
	defer ticker.Stop()

	trigger := port.TriggerInitial
	for {
		if err := s.drain(ctx, routerID, trigger, send); err != nil {
			if ctx.Err() != nil {
				return nil // остановка во время выдачи — штатная
			}
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-signals:
			trigger = port.TriggerNotify
		case <-ticker.C:
			trigger = port.TriggerFallback
		}
	}
}

// drain выдаёт команды роутера одну за другой, пока они есть.
func (s *CommandService) drain(ctx context.Context, routerID string, trigger port.WatchTrigger, send func(model.Command) error) error {
	for {
		cmd, _, err := s.store.IssueNext(ctx, routerID)
		if err != nil {
			return s.storageError(ctx, "выдача потоку", err)
		}
		if cmd == nil {
			return nil
		}
		s.watch.Metrics.WatchDelivery(trigger)
		if !cmd.CreatedAt.IsZero() {
			s.metrics.DispatchObserved(s.clock.Now().Sub(cmd.CreatedAt))
		}
		if err := send(*cmd); err != nil {
			return err
		}
	}
}
