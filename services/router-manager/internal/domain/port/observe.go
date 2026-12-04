package port

import (
	"time"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
)

// Значения меток для Metrics (FR-022). Без меток router_id и command_id.
type PollSource string

type PollResult string

const (
	SourceCache PollSource = "cache"
	SourceDB    PollSource = "db"

	ResultCommand PollResult = "command"
	ResultEmpty   PollResult = "empty"
)

// Имена операций кэша для метрики router_manager_cache_errors_total{op}.
const (
	CacheOpGet        = "get"
	CacheOpGeneration = "generation"
	CacheOpSet        = "set"
	CacheOpBump       = "bump"
	CacheOpWake       = "wake" // сигнал потокам WatchCommands (Redis Pub/Sub), ADR-0028
)

// Metrics — события домена для метрик. Реализация — client_golang в adapter/out (observability).
type Metrics interface {
	// Poll — router_manager_polls_total{source,result}.
	Poll(source PollSource, result PollResult)
	// CommandCreated — router_manager_commands_created_total{type}.
	CommandCreated(t model.CommandType)
	// DispatchObserved — router_manager_command_dispatch_seconds: создание → выдача.
	DispatchObserved(d time.Duration)
	// CompletionObserved — router_manager_command_completion_seconds{outcome}: выдача → ответ.
	CompletionObserved(outcome model.Outcome, d time.Duration)
	// CommandStuck — router_manager_commands_stuck_total{type}.
	CommandStuck(t model.CommandType)
	// CacheError — router_manager_cache_errors_total{op}.
	CacheError(op string)
	// LateReport — router_manager_late_reports_total: ответ на команду, уже переведённую в TIMEOUT.
	LateReport()
	// CommandsByStatus — router_manager_commands{status} (снимок по базе).
	CommandsByStatus(counts map[model.Status]int64)
	// EventsPending — router_manager_events_pending.
	EventsPending(n int64)
}
