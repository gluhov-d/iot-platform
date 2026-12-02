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
}

// NewMetrics создаёт метрики эмулятора и регистрирует их в новом реестре.
func NewMetrics() *Metrics {
	m := &Metrics{
		reg: prometheus.NewRegistry(),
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
	m.reg.MustRegister(m.polls, m.pollDuration, m.commands, m.reports, m.silent)
	return m
}

// Registry — реестр для HTTP-экспорта /metrics.
func (m *Metrics) Registry() *prometheus.Registry {
	return m.reg
}
