// Package redis — адаптер Redis: одноразовость подписи роутера (негативный кэш — в cache.go, отдельная задача).
package redis

import (
	"context"
	"errors"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// Doer — произвольная команда Redis; подходят *redis.Client, FailoverClient и UniversalClient.
type Doer interface {
	Do(ctx context.Context, args ...any) *goredis.Cmd
}

// Replay записывает принятую подпись командой SET NX PX по ключу router:sig:v1:{routerId}:{sig} (data-model.md).
type Replay struct {
	client Doer
}

// NewReplay создаёт адаптер над клиентом Redis.
func NewReplay(client Doer) *Replay {
	return &Replay{client: client}
}

// Remember возвращает true, если ключ записан впервые, false — ключ уже есть (повтор подписи).
// Ошибка — сбой Redis или срок вызова; причину наружу не отдаёт вызывающий (журнал).
func (r *Replay) Remember(ctx context.Context, routerID, sig string, ttl time.Duration) (bool, error) {
	key := "router:sig:v1:" + routerID + ":" + sig
	err := r.client.Do(ctx, "SET", key, "1", "NX", "PX", ttl.Milliseconds()).Err()
	if errors.Is(err, goredis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}
