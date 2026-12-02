package port

import (
	"context"
	"time"
)

// NegCache — негативный кэш «нет команды» с поколением роутера (Redis платформы, ADR-0022).
// Ошибки кэша домен не поднимает выше: при ошибке путь идёт через хранилище.
type NegCache interface {
	// Generation — текущее поколение роутера; пустая строка, если поколения нет.
	Generation(ctx context.Context, routerID string) (string, error)
	// HasEmpty — есть ли запись «нет команды».
	HasEmpty(ctx context.Context, routerID string) (bool, error)
	// MarkEmptyIfGeneration — записать «нет команды» на ttl, только если поколение всё ещё gen.
	// false — поколение изменилось (команда создана во время опроса), запись не сделана.
	MarkEmptyIfGeneration(ctx context.Context, routerID, gen string, ttl time.Duration) (bool, error)
	// BumpGeneration — после фиксации команды: поколение +1 (срок genTTL) и удаление записи «нет команды».
	BumpGeneration(ctx context.Context, routerID string, genTTL time.Duration) error
}
