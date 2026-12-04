package redis

import (
	"context"
	"errors"
	"fmt"
	"time"

	gr "github.com/redis/go-redis/v9"
)

// Client — команды Redis и Lua: подходят *redis.Client и FailoverClient.
type Client interface {
	Doer
	gr.Scripter
}

// Ключи и скрипты — data-model.md, раздел «Redis».
const (
	noneKeyPrefix = "router:cmd:none:v1:"
	genKeyPrefix  = "router:cmd:gen:v1:"
)

// markEmptyScript: запись «нет команды», только если поколение не изменилось (KEYS[1] — none, KEYS[2] — gen).
var markEmptyScript = gr.NewScript(`local g = redis.call('GET', KEYS[2]) or '' if g == ARGV[1] then redis.call('SET', KEYS[1], '1', 'PX', ARGV[2]) return 1 end return 0`)

// bumpScript: после фиксации команды — поколение +1 со сроком, удаление записи «нет команды» (KEYS[1] — gen, KEYS[2] — none).
var bumpScript = gr.NewScript(`redis.call('INCR', KEYS[1]) redis.call('PEXPIRE', KEYS[1], ARGV[1]) redis.call('DEL', KEYS[2]) return 1`)

// Cache реализует port.NegCache поверх Redis. Ошибки отдаёт наверх: решение «идти в базу» — у домена.
type Cache struct {
	client Client
}

// NewCache создаёт негативный кэш над клиентом Redis.
func NewCache(client Client) *Cache {
	return &Cache{client: client}
}

// Generation — текущее поколение роутера; пустая строка, если ключа нет (redis.Nil — не ошибка).
func (c *Cache) Generation(ctx context.Context, routerID string) (string, error) {
	v, err := c.client.Do(ctx, "GET", genKeyPrefix+routerID).Text()
	if errors.Is(err, gr.Nil) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("redis: поколение: %w", err)
	}
	return v, nil
}

// HasEmpty — есть ли запись «нет команды».
func (c *Cache) HasEmpty(ctx context.Context, routerID string) (bool, error) {
	n, err := c.client.Do(ctx, "EXISTS", noneKeyPrefix+routerID).Int64()
	if err != nil {
		return false, fmt.Errorf("redis: нет команды: %w", err)
	}
	return n > 0, nil
}

// MarkEmptyIfGeneration записывает «нет команды» на ttl, только если поколение всё ещё gen.
// false — поколение изменилось, запись не сделана.
func (c *Cache) MarkEmptyIfGeneration(ctx context.Context, routerID, gen string, ttl time.Duration) (bool, error) {
	n, err := markEmptyScript.Run(ctx, c.client,
		[]string{noneKeyPrefix + routerID, genKeyPrefix + routerID}, gen, ttl.Milliseconds()).Int64()
	if err != nil {
		return false, fmt.Errorf("redis: запись «нет команды»: %w", err)
	}
	return n == 1, nil
}

// BumpGeneration — поколение +1 (срок genTTL) и удаление записи «нет команды».
func (c *Cache) BumpGeneration(ctx context.Context, routerID string, genTTL time.Duration) error {
	if err := bumpScript.Run(ctx, c.client,
		[]string{genKeyPrefix + routerID, noneKeyPrefix + routerID}, genTTL.Milliseconds()).Err(); err != nil {
		return fmt.Errorf("redis: поколение: %w", err)
	}
	return nil
}
