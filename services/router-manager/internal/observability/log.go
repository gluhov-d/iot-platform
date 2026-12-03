// Package observability — журнал, трассы и метрики router-manager (FR-022, FR-023).
// Пакет зависит от портов домена и проверок подписи только через их интерфейсы; домен о нём не знает.
package observability

import (
	"context"
	"io"
	"log/slog"

	"go.opentelemetry.io/otel/trace"
)

// NewLogger создаёт JSON-журнал в w с уровнем level (LOG_LEVEL: DEBUG, INFO, WARN, ERROR; пусто или иное — INFO).
// Если в контексте записи есть спан, в строку добавляются traceId и spanId.
func NewLogger(w io.Writer, level string) *slog.Logger {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		lvl = slog.LevelInfo
	}
	return slog.New(traceHandler{inner: slog.NewJSONHandler(w, &slog.HandlerOptions{Level: lvl})})
}

// NewEventHandler создаёт обработчик строк событий для оповещения (command_stuck) в тот же поток w.
// Уровень не связан с LOG_LEVEL: строка события для оповещения не должна зависеть от уровня журнала.
// Каждая запись уходит в w одним вызовом Write, поэтому строки общего журнала и событий не смешиваются.
func NewEventHandler(w io.Writer) slog.Handler {
	return traceHandler{inner: slog.NewJSONHandler(w, &slog.HandlerOptions{Level: slog.LevelDebug})}
}

// traceHandler добавляет идентификаторы трассы из контекста; остальное делает обработчик JSON.
type traceHandler struct {
	inner slog.Handler
}

func (h traceHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return h.inner.Enabled(ctx, l)
}

func (h traceHandler) Handle(ctx context.Context, r slog.Record) error {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		r.AddAttrs(
			slog.String("traceId", sc.TraceID().String()),
			slog.String("spanId", sc.SpanID().String()),
		)
	}
	return h.inner.Handle(ctx, r)
}

func (h traceHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return traceHandler{inner: h.inner.WithAttrs(attrs)}
}

func (h traceHandler) WithGroup(name string) slog.Handler {
	return traceHandler{inner: h.inner.WithGroup(name)}
}
