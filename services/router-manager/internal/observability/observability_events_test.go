package observability

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/adapter/in/grpc/auth"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/port"
)

// sample возвращает значение серии метрики с заданными метками (0, если серии нет).
func sample(t *testing.T, m *Metrics, name string, labels map[string]string) float64 {
	t.Helper()
	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, metric := range mf.GetMetric() {
			if matches(metric.GetLabel(), labels) {
				if c := metric.GetCounter(); c != nil {
					return c.GetValue()
				}
				if g := metric.GetGauge(); g != nil {
					return g.GetValue()
				}
				return float64(metric.GetHistogram().GetSampleCount())
			}
		}
	}
	return 0
}

// matches — все метки из want есть в серии с теми же значениями (nil — любая серия).
func matches(pairs []*dto.LabelPair, want map[string]string) bool {
	for k, v := range want {
		found := false
		for _, lp := range pairs {
			if lp.GetName() == k && lp.GetValue() == v {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func TestMetricsRecordDomainAndAuthEvents(t *testing.T) {
	m := NewMetrics()

	m.CommandCreated(model.TypeUpdateAgent)
	m.CommandStuck(model.TypeReboot)
	m.DispatchObserved(time.Second)
	m.CompletionObserved(model.OutcomeFailed, time.Second)
	m.CacheError(port.CacheOpBump)
	m.LateReport()
	m.LateReport()
	m.EventsPending(3)
	m.CommandsByStatus(map[model.Status]int64{model.StatusSent: 4})
	m.ReplayCheck("redis", auth.ResultAccepted)
	m.ReplayCheck("postgres", "replay")
	m.AuthFailure("unauthenticated")
	m.ObserveCall("/iotplatform.router.v1.RouterAdminService/CreateCommand", "InvalidArgument", time.Millisecond)

	checks := []struct {
		name   string
		labels map[string]string
		want   float64
	}{
		{"router_manager_commands_created_total", map[string]string{"type": "UPDATE_AGENT"}, 1},
		{"router_manager_commands_stuck_total", map[string]string{"type": "REBOOT"}, 1},
		{"router_manager_command_dispatch_seconds", nil, 1},
		{"router_manager_command_completion_seconds", map[string]string{"outcome": "FAILED"}, 1},
		{"router_manager_cache_errors_total", map[string]string{"op": "bump"}, 1},
		{"router_manager_late_reports_total", nil, 2},
		{"router_manager_events_pending", nil, 3},
		{"router_manager_commands", map[string]string{"status": "SENT"}, 4},
		{"router_manager_commands", map[string]string{"status": "NEW"}, 0},
		{"router_manager_replay_checks_total", map[string]string{"store": "redis", "result": "accepted"}, 1},
		{"router_manager_replay_checks_total", map[string]string{"store": "postgres", "result": "replay"}, 1},
		{"router_manager_auth_failures_total", map[string]string{"reason": "unauthenticated"}, 1},
		{"grpc_server_handled_total", map[string]string{"grpc_service": "iotplatform.router.v1.RouterAdminService", "grpc_method": "CreateCommand", "grpc_code": "InvalidArgument"}, 1},
		{"grpc_server_handling_seconds", map[string]string{"grpc_service": "iotplatform.router.v1.RouterAdminService", "grpc_method": "CreateCommand"}, 1},
	}
	for _, c := range checks {
		if got := sample(t, m, c.name, c.labels); got != c.want {
			t.Errorf("%s%v = %v, want %v", c.name, c.labels, got, c.want)
		}
	}
}

func TestMetricsHandlerServesPrometheusText(t *testing.T) {
	m := NewMetrics()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("код = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "router_manager_polls_total") {
		t.Fatalf("в ответе нет router_manager_polls_total")
	}
}

func TestSplitMethod(t *testing.T) {
	cases := map[string][2]string{
		"/iotplatform.router.v1.RouterAgentService/PollCommand": {"iotplatform.router.v1.RouterAgentService", "PollCommand"},
		"PollCommand": {"", "PollCommand"},
	}
	for in, want := range cases {
		svc, method := splitMethod(in)
		if svc != want[0] || method != want[1] {
			t.Errorf("splitMethod(%q) = %q, %q; want %q, %q", in, svc, method, want[0], want[1])
		}
	}
}

func TestSetupTracingInstallsGlobalProviderAndPropagator(t *testing.T) {
	shutdown, err := SetupTracing(context.Background(), "http://127.0.0.1:1", "router-manager")
	if err != nil {
		t.Fatalf("SetupTracing: %v", err)
	}
	defer func() { _ = shutdown(context.Background()) }()

	if _, ok := otel.GetTracerProvider().(*sdktrace.TracerProvider); !ok {
		t.Fatalf("глобальный провайдер трасс не SDK: %T", otel.GetTracerProvider())
	}
	if !strings.Contains(strings.Join(otel.GetTextMapPropagator().Fields(), ","), "traceparent") {
		t.Fatalf("распространение W3C TraceContext не включено")
	}
}
