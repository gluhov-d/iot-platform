package redis

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	gr "github.com/redis/go-redis/v9"
)

// SlogLogger — журнал клиента go-redis (Sentinel, пул соединений) через журнал сервиса: JSON-строки с уровнем и
// traceId из контекста вместо текста «redis: …» в stdout (FR-023). Подключается SetClientLogger при старте.
type SlogLogger struct {
	logger *slog.Logger
}

// NewSlogLogger оборачивает журнал сервиса; записи помечаются component=go-redis.
func NewSlogLogger(logger *slog.Logger) *SlogLogger {
	return &SlogLogger{logger: logger.With("component", "go-redis")}
}

// Printf — интерфейс журнала go-redis. Уровня у клиента нет: сообщения с ошибкой — WARN, остальные — INFO.
func (l *SlogLogger) Printf(ctx context.Context, format string, v ...any) {
	msg := fmt.Sprintf(format, v...)
	level := slog.LevelInfo
	if lower := strings.ToLower(msg); strings.Contains(lower, "fail") || strings.Contains(lower, "error") {
		level = slog.LevelWarn
	}
	l.logger.Log(ctx, level, msg)
}

// SetClientLogger направляет журнал go-redis (глобальный для процесса) в журнал сервиса.
func SetClientLogger(logger *slog.Logger) {
	gr.SetLogger(NewSlogLogger(logger))
}
