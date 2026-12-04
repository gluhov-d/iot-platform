package emulator_test

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/gluhov-d/iot-platform/services/router-manager/emulator"
	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
)

// FR-027: p95/p99 считаются по методу «ближайший ранг»: ранг = ceil(p × n), 1-based.
func TestLatencyRecorder_Percentiles(t *testing.T) {
	r := emulator.NewLatencyRecorder()
	for i := 100; i >= 1; i-- { // порядок записи не важен
		r.Observe(time.Duration(i) * time.Millisecond)
	}
	cases := []struct {
		p    float64
		want time.Duration
	}{{0.50, 50 * time.Millisecond}, {0.95, 95 * time.Millisecond}, {0.99, 99 * time.Millisecond}, {1, 100 * time.Millisecond}}
	for _, tc := range cases {
		if got := r.Percentile(tc.p); got != tc.want {
			t.Errorf("p%.0f = %v, ожидалось %v", tc.p*100, got, tc.want)
		}
	}
	if r.Count() != 100 {
		t.Errorf("Count = %d, ожидалось 100", r.Count())
	}
}

func TestLatencyRecorder_EmptyReturnsZero(t *testing.T) {
	if got := emulator.NewLatencyRecorder().Percentile(0.99); got != 0 {
		t.Errorf("p99 пустого рекордера = %v, ожидалось 0", got)
	}
}

// Доля ответов из кэша — по приросту router_manager_polls_total{source} у всех экземпляров между снимками.
func TestPollSources_ParsesServiceMetricsText(t *testing.T) {
	text := `# HELP router_manager_polls_total Опросы
# TYPE router_manager_polls_total counter
router_manager_polls_total{result="command",source="db"} 7
router_manager_polls_total{result="empty",source="cache"} 900
router_manager_polls_total{result="empty",source="db"} 93
router_manager_polls_total_other{source="cache"} 5
router_manager_command_duration_seconds_count 4
`
	cache, db, err := emulator.PollSources(strings.NewReader(text))
	if err != nil {
		t.Fatalf("PollSources: %v", err)
	}
	if cache != 900 || db != 100 {
		t.Errorf("cache/db = %v/%v, ожидалось 900/100", cache, db)
	}
}

func TestPollSources_BadValueIsError(t *testing.T) {
	_, _, err := emulator.PollSources(strings.NewReader(`router_manager_polls_total{result="empty",source="db"} abc` + "\n"))
	if err == nil {
		t.Fatal("ожидалась ошибка разбора числа")
	}
}

func TestCacheShare(t *testing.T) {
	if got, ok := emulator.CacheShare(emulator.SourceCounts{Cache: 100, DB: 100}, emulator.SourceCounts{Cache: 900, DB: 300}); !ok || got != 0.8 {
		t.Errorf("CacheShare = %v, %v, ожидалось 0.8, true (прирост кэша 800, базы 200)", got, ok)
	}
	if _, ok := emulator.CacheShare(emulator.SourceCounts{Cache: 5, DB: 5}, emulator.SourceCounts{Cache: 5, DB: 5}); ok {
		t.Error("без прироста доля неизвестна, ожидалось ok=false")
	}
}

// Сводка: частота = опросы / длительность; ошибки не попадают в задержки.
func TestSummarize_RateAndErrors(t *testing.T) {
	m := emulator.NewMetrics()
	m.Latencies().Observe(10 * time.Millisecond)
	m.Latencies().Observe(20 * time.Millisecond)
	s := emulator.Summarize(m.Latencies(), 4, 1, 2*time.Second)
	if s.Polls != 4 || s.Errors != 1 || s.Rate != 2 {
		t.Errorf("сводка = %+v, ожидалось Polls=4 Errors=1 Rate=2", s)
	}
	if s.P99 != 20*time.Millisecond {
		t.Errorf("P99 = %v, ожидалось 20ms", s.P99)
	}
	out := s.String()
	for _, want := range []string{"polls=4", "errors=1", "rate=2.0/s", "p95=", "p99="} {
		if !strings.Contains(out, want) {
			t.Errorf("в сводке нет %q: %s", want, out)
		}
	}
}

// Флот записывает длительность каждого успешного опроса в рекордер метрик.
func TestFleet_RecordsLatencyOfSuccessfulPolls(t *testing.T) {
	kr := testKeyring(t)
	h := &hangReportStub{} // первый опрос — команда, остальные пустые; ReportResult прерывается по сроку
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	routerv1.RegisterRouterAgentServiceServer(srv, h)
	go func() { _ = srv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(); srv.Stop() })

	m := emulator.NewMetrics()
	cancel, _ := runFleet(t, routerv1.NewRouterAgentServiceClient(conn), kr, emulator.Settings{
		CallTimeout: 100 * time.Millisecond, Routers: 1, Prefix: "lat-", PollInterval: 10 * time.Millisecond, Seed: 1,
	}, m)
	defer cancel()
	waitFor(t, 5*time.Second, "записаны задержки успешных опросов", func() bool { return m.Latencies().Count() >= 3 })
}

func TestMetrics_PollTotalsCountsAllResults(t *testing.T) {
	m := emulator.NewMetrics()
	total, errs := m.PollTotals()
	if total != 0 || errs != 0 {
		t.Fatalf("пустые метрики дали %d/%d", total, errs)
	}
	m.AddPollForTest("empty", 3)
	m.AddPollForTest("command", 2)
	m.AddPollForTest("error", 1)
	if total, errs = m.PollTotals(); total != 6 || errs != 1 {
		t.Errorf("PollTotals = %d/%d, ожидалось 6/1", total, errs)
	}
}

// Сводка задержки выдачи (по created_at команды): p50/p95/p99 и число команд; без команд в строке этих полей нет.
func TestSummarize_DeliveryDelays(t *testing.T) {
	d := emulator.NewLatencyRecorder()
	for i := 100; i >= 1; i-- {
		d.Observe(time.Duration(i) * time.Millisecond)
	}
	s := emulator.Summarize(emulator.NewLatencyRecorder(), 0, 0, time.Second).WithDeliveries(d)
	if s.DeliveryCount != 100 || s.DeliveryP50 != 50*time.Millisecond || s.DeliveryP95 != 95*time.Millisecond || s.DeliveryP99 != 99*time.Millisecond {
		t.Fatalf("сводка выдачи = %+v, want n=100 p50=50ms p95=95ms p99=99ms", s)
	}
	out := s.String()
	for _, want := range []string{"deliver_n=100", "deliver_p50=50ms", "deliver_p95=95ms", "deliver_p99=99ms", "deliver_max=100ms"} {
		if !strings.Contains(out, want) {
			t.Errorf("в сводке нет %q: %s", want, out)
		}
	}
	empty := emulator.Summarize(emulator.NewLatencyRecorder(), 0, 0, time.Second).WithDeliveries(emulator.NewLatencyRecorder())
	if strings.Contains(empty.String(), "deliver_") {
		t.Errorf("без команд в сводке не должно быть задержки выдачи: %s", empty.String())
	}
}
