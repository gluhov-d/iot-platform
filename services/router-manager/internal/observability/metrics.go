package observability

import (
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/adapter/in/grpc/auth"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/port"
)

// Metrics — метрики router-manager на собственном реестре. Без меток router_id и command_id (FR-022).
// Все серии известных значений меток заводятся при создании: иначе метрика с метками не видна,
// пока не случится первое событие.
type Metrics struct {
	reg *prometheus.Registry

	polls        *prometheus.CounterVec
	created      *prometheus.CounterVec
	dispatch     prometheus.Histogram
	completion   *prometheus.HistogramVec
	stuck        *prometheus.CounterVec
	cacheErrors  *prometheus.CounterVec
	late         prometheus.Counter
	commands     *prometheus.GaugeVec
	eventsPend   prometheus.Gauge
	replay       *prometheus.CounterVec
	authFailures *prometheus.CounterVec
	grpcHandled  *prometheus.CounterVec
	grpcSeconds  *prometheus.HistogramVec

	watchStreams    prometheus.Gauge
	watchDeliveries *prometheus.CounterVec
}

var (
	_ port.Metrics       = (*Metrics)(nil)
	_ port.WatchMetrics  = (*Metrics)(nil)
	_ auth.ReplayMetrics = (*Metrics)(nil)
)

// Значения меток, которых нет в домене и в пакете auth: причины отказа и результат проверки подписи.
const (
	reasonUnauthenticated  = "unauthenticated"
	reasonPermissionDenied = "permission_denied"
)

// grpcMethods — методы сервиса; серии заводятся заранее (имена — из контракта protos).
var grpcMethods = [][2]string{
	{"iotplatform.router.v1.RouterAdminService", "CreateCommand"},
	{"iotplatform.router.v1.RouterAdminService", "GetCommand"},
	{"iotplatform.router.v1.RouterAdminService", "FindCommandByRequestId"},
	{"iotplatform.router.v1.RouterAdminService", "CancelCommand"},
	{"iotplatform.router.v1.RouterAgentService", "PollCommand"},
	{"iotplatform.router.v1.RouterAgentService", "WatchCommands"},
	{"iotplatform.router.v1.RouterAgentService", "ReportResult"},
}

// NewMetrics создаёт набор метрик на новом реестре.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		reg: reg,
		polls: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "router_manager_polls_total", Help: "Опросы роутеров по источнику ответа и результату.",
		}, []string{"source", "result"}),
		created: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "router_manager_commands_created_total", Help: "Команды, созданные этим экземпляром, по типу.",
		}, []string{"type"}),
		dispatch: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "router_manager_command_dispatch_seconds", Help: "Время от создания команды до её выдачи роутеру.",
		}),
		completion: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "router_manager_command_completion_seconds", Help: "Время от выдачи команды до ответа роутера по итогу.",
		}, []string{"outcome"}),
		stuck: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "router_manager_commands_stuck_total", Help: "Команды, переведённые в FAILED по сроку ответа, по типу.",
		}, []string{"type"}),
		cacheErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "router_manager_cache_errors_total", Help: "Ошибки негативного кэша по операции.",
		}, []string{"op"}),
		late: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "router_manager_late_reports_total", Help: "Ответы роутеров на команды, уже переведённые в TIMEOUT.",
		}),
		commands: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "router_manager_commands", Help: "Команды по статусам (снимок по базе).",
		}, []string{"status"}),
		eventsPend: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "router_manager_events_pending", Help: "Неотправленные события outbox.",
		}),
		replay: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "router_manager_replay_checks_total", Help: "Проверки одноразовости подписи роутера по хранилищу и результату.",
		}, []string{"store", "result"}),
		authFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "router_manager_auth_failures_total", Help: "Отказы проверки вызывающего по причине.",
		}, []string{"reason"}),
		grpcHandled: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "grpc_server_handled_total", Help: "Завершённые вызовы gRPC сервера по методу и коду.",
		}, []string{"grpc_service", "grpc_method", "grpc_code"}),
		grpcSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "grpc_server_handling_seconds", Help: "Время обработки вызова gRPC сервером.",
		}, []string{"grpc_service", "grpc_method"}),
		watchStreams: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "router_manager_watch_streams", Help: "Открытые потоки WatchCommands этого экземпляра.",
		}),
		watchDeliveries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "router_manager_watch_deliveries_total", Help: "Команды, выданные потокам WatchCommands, по причине проверки базы (initial, notify, fallback).",
		}, []string{"trigger"}),
	}
	reg.MustRegister(
		m.polls, m.created, m.dispatch, m.completion, m.stuck, m.cacheErrors, m.late,
		m.commands, m.eventsPend, m.replay, m.authFailures, m.grpcHandled, m.grpcSeconds,
		m.watchStreams, m.watchDeliveries,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	for _, s := range []port.PollSource{port.SourceCache, port.SourceDB} {
		for _, r := range []port.PollResult{port.ResultCommand, port.ResultEmpty} {
			m.polls.WithLabelValues(string(s), string(r))
		}
	}
	for _, t := range []model.CommandType{model.TypeReboot, model.TypeUpdateAgent} {
		m.created.WithLabelValues(string(t))
		m.stuck.WithLabelValues(string(t))
	}
	for _, o := range []model.Outcome{model.OutcomeSuccess, model.OutcomeFailed} {
		m.completion.WithLabelValues(string(o))
	}
	for _, op := range []string{port.CacheOpGet, port.CacheOpGeneration, port.CacheOpSet, port.CacheOpBump, port.CacheOpWake} {
		m.cacheErrors.WithLabelValues(op)
	}
	for _, st := range allStatuses {
		m.commands.WithLabelValues(string(st))
	}
	for _, store := range []string{auth.StoreRedis, auth.StorePostgres} {
		for _, r := range []string{auth.ResultAccepted, auth.ResultReplay, auth.ResultError} {
			m.replay.WithLabelValues(store, r)
		}
	}
	for _, reason := range []string{reasonUnauthenticated, reasonPermissionDenied} {
		m.authFailures.WithLabelValues(reason)
	}
	for _, trig := range []port.WatchTrigger{port.TriggerInitial, port.TriggerNotify, port.TriggerFallback} {
		m.watchDeliveries.WithLabelValues(string(trig))
	}
	for _, mt := range grpcMethods {
		m.grpcHandled.WithLabelValues(mt[0], mt[1], "OK")
		m.grpcSeconds.WithLabelValues(mt[0], mt[1])
	}
	return m
}

var allStatuses = []model.Status{model.StatusNew, model.StatusSent, model.StatusSuccess, model.StatusFailed, model.StatusCancelled}

// Registry — реестр метрик (для HTTP-обработчика и проверок).
func (m *Metrics) Registry() *prometheus.Registry { return m.reg }

// Handler отдаёт метрики в текстовом формате Prometheus (/metrics на служебном порту).
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{})
}

// Poll — router_manager_polls_total{source,result}.
func (m *Metrics) Poll(source port.PollSource, result port.PollResult) {
	m.polls.WithLabelValues(string(source), string(result)).Inc()
}

// CommandCreated — router_manager_commands_created_total{type}.
func (m *Metrics) CommandCreated(t model.CommandType) {
	m.created.WithLabelValues(string(t)).Inc()
}

// DispatchObserved — router_manager_command_dispatch_seconds.
func (m *Metrics) DispatchObserved(d time.Duration) {
	m.dispatch.Observe(d.Seconds())
}

// CompletionObserved — router_manager_command_completion_seconds{outcome}.
func (m *Metrics) CompletionObserved(outcome model.Outcome, d time.Duration) {
	m.completion.WithLabelValues(string(outcome)).Observe(d.Seconds())
}

// CommandStuck — router_manager_commands_stuck_total{type}.
func (m *Metrics) CommandStuck(t model.CommandType) {
	m.stuck.WithLabelValues(string(t)).Inc()
}

// CacheError — router_manager_cache_errors_total{op}.
func (m *Metrics) CacheError(op string) {
	m.cacheErrors.WithLabelValues(op).Inc()
}

// LateReport — router_manager_late_reports_total.
func (m *Metrics) LateReport() {
	m.late.Inc()
}

// CommandsByStatus — router_manager_commands{status}; статус без команд — 0.
func (m *Metrics) CommandsByStatus(counts map[model.Status]int64) {
	for _, st := range allStatuses {
		m.commands.WithLabelValues(string(st)).Set(float64(counts[st]))
	}
}

// EventsPending — router_manager_events_pending.
func (m *Metrics) EventsPending(n int64) {
	m.eventsPend.Set(float64(n))
}

// ReplayCheck — router_manager_replay_checks_total{store,result} (auth.ReplayMetrics); значения — из auth (FR-022).
func (m *Metrics) ReplayCheck(store, result string) {
	m.replay.WithLabelValues(store, result).Inc()
}

// AuthFailure — router_manager_auth_failures_total{reason}: отказ проверки вызывающего.
func (m *Metrics) AuthFailure(reason string) {
	m.authFailures.WithLabelValues(reason).Inc()
}

// ObserveCall — grpc_server_handled_total и grpc_server_handling_seconds для вызова fullMethod
// (вида /пакет.Сервис/Метод) с кодом code (имя кода gRPC).
func (m *Metrics) ObserveCall(fullMethod, code string, d time.Duration) {
	svc, method := splitMethod(fullMethod)
	m.grpcHandled.WithLabelValues(svc, method, code).Inc()
	m.grpcSeconds.WithLabelValues(svc, method).Observe(d.Seconds())
}

// splitMethod делит полное имя метода на сервис и метод.
func splitMethod(full string) (string, string) {
	trimmed := strings.TrimPrefix(full, "/")
	i := strings.LastIndex(trimmed, "/")
	if i < 0 {
		return "", trimmed
	}
	return trimmed[:i], trimmed[i+1:]
}

// WatchDelivery — router_manager_watch_deliveries_total{trigger}.
func (m *Metrics) WatchDelivery(trigger port.WatchTrigger) {
	m.watchDeliveries.WithLabelValues(string(trigger)).Inc()
}

// WatchStreamOpened — router_manager_watch_streams: поток открыт (rgrpc.WatchTelemetry).
func (m *Metrics) WatchStreamOpened() { m.watchStreams.Inc() }

// WatchStreamClosed — router_manager_watch_streams: поток закрыт.
func (m *Metrics) WatchStreamClosed() { m.watchStreams.Dec() }
