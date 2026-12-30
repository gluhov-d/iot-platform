package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/adapter/in/grpc/auth"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/port"
)

// Метрики реализуют интерфейсы домена и проверки подписи (компиляция проверяет соответствие).
var (
	_ port.Metrics       = (*Metrics)(nil)
	_ port.WatchMetrics  = (*Metrics)(nil)
	_ auth.ReplayMetrics = (*Metrics)(nil)
)

// fr022Metrics — имена метрик из spec.md FR-022 (дословно), плюс метрики gRPC из того же пункта.
var fr022Metrics = []string{
	"router_manager_polls_total",
	"router_manager_commands_created_total",
	"router_manager_commands",
	"router_manager_command_dispatch_seconds",
	"router_manager_command_completion_seconds",
	"router_manager_commands_stuck_total",
	"router_manager_cache_errors_total",
	"router_manager_late_reports_total",
	"router_manager_replay_checks_total",
	"router_manager_events_pending",
	"router_manager_auth_failures_total",
	"router_manager_watch_streams",
	"router_manager_watch_deliveries_total",
	"grpc_server_handled_total",
	"grpc_server_handling_seconds",
}

// forbiddenLabels — метки, которых быть не должно ни у одной метрики (FR-022).
var forbiddenLabels = map[string]bool{"router_id": true, "command_id": true}

func TestLogCarriesTraceAndSpanFromContext(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	defer func() { _ = tp.Shutdown(context.Background()) }()

	var buf bytes.Buffer
	logger := NewLogger(&buf, "INFO")

	ctx, span := tp.Tracer("test").Start(context.Background(), "poll")
	logger.InfoContext(ctx, "с трассой", "event", "probe")
	span.End()

	sc := span.SpanContext()
	rec := decodeLine(t, buf.String())
	if got := rec["traceId"]; got != sc.TraceID().String() {
		t.Fatalf("traceId = %v, want %s", got, sc.TraceID())
	}
	if got := rec["spanId"]; got != sc.SpanID().String() {
		t.Fatalf("spanId = %v, want %s", got, sc.SpanID())
	}
	if rec["msg"] != "с трассой" || rec["level"] != "INFO" {
		t.Fatalf("msg/level = %v/%v, want «с трассой»/INFO", rec["msg"], rec["level"])
	}
	if n := len(exp.GetSpans()); n != 1 {
		t.Fatalf("спанов в экспортёре = %d, want 1", n)
	}
}

func TestLogWithoutSpanHasNoTraceFields(t *testing.T) {
	var buf bytes.Buffer
	NewLogger(&buf, "INFO").InfoContext(context.Background(), "без трассы")

	rec := decodeLine(t, buf.String())
	for _, key := range []string{"traceId", "spanId"} {
		if _, ok := rec[key]; ok {
			t.Fatalf("поле %s есть без спана: %v", key, rec)
		}
	}
}

func TestLogLevelFromConfig(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger(&buf, "WARN")
	logger.Info("ниже порога")
	logger.Warn("на пороге")

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("строк = %d, want 1 (INFO отсечён при LOG_LEVEL=WARN): %q", len(lines), buf.String())
	}
	if rec := decodeLine(t, lines[0]); rec["msg"] != "на пороге" {
		t.Fatalf("msg = %v, want «на пороге»", rec["msg"])
	}
}

// Строка событий записывается при любом LOG_LEVEL: обработчик событий не зависит от уровня общего журнала.
func TestEventHandlerWritesWarnRegardlessOfLogLevel(t *testing.T) {
	var common bytes.Buffer
	NewLogger(&common, "ERROR").Warn("ниже порога общего журнала")
	if common.Len() != 0 {
		t.Fatalf("общий журнал при ERROR пишет WARN: %q", common.String())
	}

	var buf bytes.Buffer
	slog.New(NewEventHandler(&buf)).LogAttrs(context.Background(), slog.LevelWarn, "command stuck",
		slog.String("event", "command_stuck"), slog.String("command_id", "cmd-1"))

	rec := decodeLine(t, buf.String())
	if rec["level"] != "WARN" || rec["msg"] != "command stuck" {
		t.Fatalf("level/msg = %v/%v, want WARN/«command stuck»", rec["level"], rec["msg"])
	}
	if rec["event"] != "command_stuck" || rec["command_id"] != "cmd-1" {
		t.Fatalf("поля = %v, want event=command_stuck, command_id=cmd-1", rec)
	}
}

func TestEventHandlerAddsTraceFieldsFromContext(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	defer func() { _ = tp.Shutdown(context.Background()) }()

	var buf bytes.Buffer
	ctx, span := tp.Tracer("test").Start(context.Background(), "publish")
	slog.New(NewEventHandler(&buf)).WarnContext(ctx, "command stuck")
	span.End()

	sc := span.SpanContext()
	rec := decodeLine(t, buf.String())
	if rec["traceId"] != sc.TraceID().String() || rec["spanId"] != sc.SpanID().String() {
		t.Fatalf("traceId/spanId = %v/%v, want %s/%s", rec["traceId"], rec["spanId"], sc.TraceID(), sc.SpanID())
	}
}

func TestMetricsRegistryHasAllFR022Names(t *testing.T) {
	m := NewMetrics()
	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	names := map[string]bool{}
	for _, mf := range mfs {
		names[mf.GetName()] = true
	}
	for _, want := range fr022Metrics {
		if !names[want] {
			t.Errorf("в реестре нет метрики %s", want)
		}
	}
}

func TestMetricsHaveNoRouterOrCommandLabels(t *testing.T) {
	m := NewMetrics()
	// Наблюдения: метки проверяются на реальных сериях, а не только на описаниях.
	m.Poll(port.SourceCache, port.ResultEmpty)
	m.CommandCreated(model.TypeReboot)
	m.CommandStuck(model.TypeUpdateAgent)
	m.ObserveCall("/iotplatform.router.v1.RouterAgentService/PollCommand", "OK", 0)

	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, mf := range mfs {
		for _, metric := range mf.GetMetric() {
			for _, lp := range metric.GetLabel() {
				if forbiddenLabels[lp.GetName()] {
					t.Fatalf("метрика %s имеет запрещённую метку %s", mf.GetName(), lp.GetName())
				}
			}
		}
	}
}

func TestMetricsPollLabelsAndValues(t *testing.T) {
	m := NewMetrics()
	m.Poll(port.SourceCache, port.ResultEmpty)
	m.Poll(port.SourceCache, port.ResultEmpty)
	m.Poll(port.SourceDB, port.ResultCommand)

	got := map[string]float64{}
	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != "router_manager_polls_total" {
			continue
		}
		for _, metric := range mf.GetMetric() {
			labels := map[string]string{}
			for _, lp := range metric.GetLabel() {
				labels[lp.GetName()] = lp.GetValue()
			}
			got[labels["source"]+"/"+labels["result"]] = metric.GetCounter().GetValue()
		}
	}
	if got["cache/empty"] != 2 || got["db/command"] != 1 {
		t.Fatalf("polls = %v, want cache/empty=2, db/command=1", got)
	}
}

// Проверка, что реестр — свой, а не глобальный: два экземпляра не конфликтуют.
func TestMetricsRegistriesAreIndependent(t *testing.T) {
	a, b := NewMetrics(), NewMetrics()
	if a.Registry() == b.Registry() || a.Registry() == prometheus.DefaultRegisterer {
		t.Fatal("реестр общий: должен быть свой у каждого экземпляра")
	}
}

func decodeLine(t *testing.T, s string) map[string]any {
	t.Helper()
	line := strings.TrimSpace(s)
	if strings.Contains(line, "\n") {
		t.Fatalf("ожидалась одна строка, получено: %q", s)
	}
	var rec map[string]any
	if err := json.Unmarshal([]byte(line), &rec); err != nil {
		t.Fatalf("строка не JSON: %v: %q", err, s)
	}
	return rec
}

// metricValues — значения серий метрики по значению одной метки (для метрик без меток — ключ "").
func metricValues(t *testing.T, m *Metrics, name, label string) map[string]float64 {
	t.Helper()
	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	out := map[string]float64{}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, metric := range mf.GetMetric() {
			key := ""
			for _, lp := range metric.GetLabel() {
				if lp.GetName() == label {
					key = lp.GetValue()
				}
			}
			if g := metric.GetGauge(); g != nil {
				out[key] = g.GetValue()
			} else {
				out[key] = metric.GetCounter().GetValue()
			}
		}
	}
	return out
}

// FR-027: серии заведены заранее — метрика видна и до первого потока.
func TestMetricsWatchSeriesExistFromStart(t *testing.T) {
	m := NewMetrics()
	got := metricValues(t, m, "router_manager_watch_deliveries_total", "trigger")
	for _, trig := range []port.WatchTrigger{port.TriggerInitial, port.TriggerNotify, port.TriggerFallback} {
		if v, ok := got[string(trig)]; !ok || v != 0 {
			t.Errorf("watch_deliveries{trigger=%s} = %v (есть: %v), want 0", trig, v, ok)
		}
	}
	if v, ok := metricValues(t, m, "router_manager_watch_streams", "")[""]; !ok || v != 0 {
		t.Errorf("watch_streams = %v (есть: %v), want 0", v, ok)
	}
}

func TestMetricsWatchDeliveriesByTrigger(t *testing.T) {
	m := NewMetrics()
	m.WatchDelivery(port.TriggerInitial)
	m.WatchDelivery(port.TriggerNotify)
	m.WatchDelivery(port.TriggerNotify)
	m.WatchDelivery(port.TriggerFallback)

	got := metricValues(t, m, "router_manager_watch_deliveries_total", "trigger")
	if got["initial"] != 1 || got["notify"] != 2 || got["fallback"] != 1 {
		t.Fatalf("watch_deliveries = %v, want initial=1 notify=2 fallback=1", got)
	}
}

func TestMetricsWatchStreamsGaugeFollowsOpenAndClose(t *testing.T) {
	m := NewMetrics()
	m.WatchStreamOpened()
	m.WatchStreamOpened()
	m.WatchStreamOpened()
	m.WatchStreamClosed()

	if v := metricValues(t, m, "router_manager_watch_streams", "")[""]; v != 2 {
		t.Fatalf("watch_streams = %v, want 2", v)
	}
}

func TestMetricsAdminMethodsArePreinitialized(t *testing.T) {
	m := NewMetrics()
	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	found := map[string]bool{}
	for _, mf := range mfs {
		if mf.GetName() != "grpc_server_handled_total" {
			continue
		}
		for _, metric := range mf.GetMetric() {
			for _, lp := range metric.GetLabel() {
				if lp.GetName() == "grpc_method" {
					found[lp.GetValue()] = true
				}
			}
		}
	}
	for _, method := range []string{"FindCommandByRequestId", "CancelCommand"} {
		if !found[method] {
			t.Errorf("нет заранее созданной gRPC метрики для %s", method)
		}
	}
}

func TestMetricsCancelledStatusIsPreinitialized(t *testing.T) {
	m := NewMetrics()
	got := metricValues(t, m, "router_manager_commands", "status")
	if value, ok := got[string(model.StatusCancelled)]; !ok || value != 0 {
		t.Fatalf("commands{status=%s} = %v (есть=%v), want 0", model.StatusCancelled, value, ok)
	}
}

// Метод потока заведён заранее вместе с остальными методами сервиса.
func TestMetricsWatchCommandsMethodSeriesExist(t *testing.T) {
	m := NewMetrics()
	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != "grpc_server_handled_total" {
			continue
		}
		for _, metric := range mf.GetMetric() {
			for _, lp := range metric.GetLabel() {
				if lp.GetName() == "grpc_method" && lp.GetValue() == "WatchCommands" {
					return
				}
			}
		}
	}
	t.Fatal("в grpc_server_handled_total нет серии WatchCommands")
}
