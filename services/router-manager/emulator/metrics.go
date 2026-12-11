package emulator

import "github.com/prometheus/client_golang/prometheus"

// Metrics — метрики эмулятора в собственном реестре (не реестр сервиса). Метки router_id и command_id не используются.
type Metrics struct {
	reg          *prometheus.Registry
	polls        *prometheus.CounterVec // result: command|empty|error
	pollDuration prometheus.Histogram
	commands     prometheus.Counter
	reports      *prometheus.CounterVec // outcome: success|failed|error
	silent       prometheus.Counter
	latencies    *LatencyRecorder
	deliveries   *LatencyRecorder
	watchStreams *prometheus.CounterVec // result: ended|error
}

// NewMetrics создаёт метрики эмулятора и регистрирует их в новом реестре.
func NewMetrics() *Metrics {
	m := &Metrics{
		reg:        prometheus.NewRegistry(),
		latencies:  NewLatencyRecorder(),
		deliveries: NewLatencyRecorder(),
		watchStreams: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "router_emulator_watch_streams_total",
			Help: "Завершённые потоки WatchCommands: ended — сервер закрыл поток со статусом OK, error — поток отклонён или оборван.",
		}, []string{"result"}),
		polls: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "router_emulator_polls_total",
			Help: "Опросы PollCommand по результату: command — пришла команда, empty — команды нет, error — вызов не удался.",
		}, []string{"result"}),
		pollDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "router_emulator_poll_duration_seconds",
			Help: "Длительность вызова PollCommand.",
		}),
		commands: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "router_emulator_commands_total",
			Help: "Команды, полученные роутерами флота.",
		}),
		reports: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "router_emulator_reports_total",
			Help: "Ответы ReportResult по исходу: success, failed, error — вызов не удался.",
		}, []string{"outcome"}),
		silent: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "router_emulator_silent_total",
			Help: "Команды, на которые роутер промолчал (ответ не отправлен).",
		}),
	}
	m.reg.MustRegister(m.polls, m.pollDuration, m.commands, m.reports, m.silent, m.watchStreams)
	m.watchStreams.WithLabelValues("ended")
	m.watchStreams.WithLabelValues("error")
	return m
}

// Latencies — длительности успешных PollCommand для сводки p95/p99 нагрузочного режима (FR-027).
func (m *Metrics) Latencies() *LatencyRecorder {
	return m.latencies
}

// Deliveries — задержка выдачи: от created_at команды до её получения роутером, в обоих режимах (FR-027).
func (m *Metrics) Deliveries() *LatencyRecorder {
	return m.deliveries
}

// PollTotals — число опросов (всех результатов) и из них с ошибкой: для сводки нагрузочного режима.
func (m *Metrics) PollTotals() (total, errs int) {
	mfs, err := m.reg.Gather()
	if err != nil {
		return 0, 0
	}
	for _, mf := range mfs {
		if mf.GetName() != "router_emulator_polls_total" {
			continue
		}
		for _, mm := range mf.GetMetric() {
			n := int(mm.GetCounter().GetValue())
			total += n
			for _, l := range mm.GetLabel() {
				if l.GetName() == "result" && l.GetValue() == "error" {
					errs += n
				}
			}
		}
	}
	return total, errs
}

// AddPollForTest увеличивает счётчик опросов; нужен только тестам сводки (счётчик закрыт, а реальные опросы требуют сервера).
func (m *Metrics) AddPollForTest(result string, n int) {
	m.polls.WithLabelValues(result).Add(float64(n))
}

// Registry — реестр для HTTP-экспорта /metrics.
func (m *Metrics) Registry() *prometheus.Registry {
	return m.reg
}
