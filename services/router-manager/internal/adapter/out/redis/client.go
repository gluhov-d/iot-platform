package redis

import (
	"context"
	"fmt"
	"net"

	"github.com/redis/go-redis/extra/redisotel/v9"
	gr "github.com/redis/go-redis/v9"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/config"
)

// NewFailoverClient создаёт клиент общего Redis платформы через Sentinel (R8) из конфигурации.
// Тайм-ауты dial/read/write — ROUTER_REDIS_TIMEOUT; ContextTimeoutEnabled — срок вызова от контекста (R7).
// dialer — подмена установки соединения; в сервисе nil. Тесты передают его, чтобы адрес мастера из Sentinel
// (имя в сети стенда) вести на проброшенный порт.
func NewFailoverClient(cfg config.Redis, dialer func(ctx context.Context, network, addr string) (net.Conn, error)) (*gr.Client, error) {
	c := gr.NewFailoverClient(&gr.FailoverOptions{
		MasterName:            cfg.MasterName,
		SentinelAddrs:         cfg.SentinelNodes,
		Password:              cfg.Password,
		Dialer:                dialer,
		DialTimeout:           cfg.Timeout,
		ReadTimeout:           cfg.Timeout,
		WriteTimeout:          cfg.Timeout,
		ContextTimeoutEnabled: true,
	})
	if err := redisotel.InstrumentTracing(c); err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("redis: трассировка: %w", err)
	}
	return c, nil
}
