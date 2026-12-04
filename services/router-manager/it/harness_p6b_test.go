//go:build integration

package it

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/gluhov-d/iot-platform/services/router-manager/emulator"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/port"
	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/observability"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

// Помощники пакета для T029–T030: несколько экземпляров за одним флотом, журнал выдачи команд роутерам,
// ожидание условий по БД и логам, чтение метрик экземпляра.

const (
	methodPoll   = "/iotplatform.router.v1.RouterAgentService/PollCommand"
	methodReport = "/iotplatform.router.v1.RouterAgentService/ReportResult"
	methodWatch  = "/iotplatform.router.v1.RouterAgentService/WatchCommands"
)

// waitFor ждёт выполнения условия (опрос раз в 100 мс) или фатально завершает тест по сроку.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("не дождались: %s (срок %v)", what, timeout)
}

// recorder — журнал выдачи: сколько раз каждая команда пришла роутеру в ответе PollCommand (T030).
type recorder struct {
	mu     sync.Mutex
	counts map[string]int
}

func newRecorder() *recorder { return &recorder{counts: map[string]int{}} }

func (r *recorder) add(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counts[id]++
}

// snapshot — копия журнала.
func (r *recorder) snapshot() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]int, len(r.counts))
	for k, v := range r.counts {
		out[k] = v
	}
	return out
}

// agentConn — соединение флота с одним экземпляром.
type agentConn struct {
	addr string
	conn *grpc.ClientConn
	cli  routerv1.RouterAgentServiceClient
}

// agentPool — клиент RouterAgentService для флота: вызовы по кругу по живым экземплярам; при Unavailable —
// повтор на следующем адресе С НОВОЙ ПОДПИСЬЮ. Повтор с прежними заголовками нельзя: экземпляр мог принять подпись
// и ответить Unavailable позже (срок хранилища), и второй экземпляр законно отвергнет её как повтор (ADR-0023) —
// ответ роутера потеряется. Экземпляр, который остановлен тестом, убирается через drop.
type agentPool struct {
	mu     sync.Mutex
	conns  []*agentConn
	next   int
	served map[string]int
	rec    *recorder
	kr     routerauth.Keyring
	resign int // повторов с новой подписью (после Unavailable)
}

// PollCommand — выдача команды с записью в журнал.
func (p *agentPool) PollCommand(ctx context.Context, in *routerv1.PollCommandRequest, opts ...grpc.CallOption) (*routerv1.PollCommandResponse, error) {
	var resp *routerv1.PollCommandResponse
	err := p.call(ctx, methodPoll, routerauth.Body{}, func(c routerv1.RouterAgentServiceClient, ctx context.Context) error {
		var err error
		resp, err = c.PollCommand(ctx, in, opts...)
		return err
	})
	if err == nil && resp.GetCommand() != nil && p.rec != nil {
		p.rec.add(resp.GetCommand().GetCommandId())
	}
	return resp, err
}

// WatchCommands — поток команд: открывается на очередном живом экземпляре (по кругу); повтор при Unavailable невозможен —
// ошибка открытия потока приходит при первом Recv. Каждая полученная команда попадает в журнал выдачи.
func (p *agentPool) WatchCommands(ctx context.Context, in *routerv1.WatchCommandsRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[routerv1.WatchCommandsResponse], error) {
	p.mu.Lock()
	n := len(p.conns)
	if n == 0 {
		p.mu.Unlock()
		return nil, status.Error(codes.Unavailable, "нет живых экземпляров")
	}
	c := p.conns[p.next%n]
	p.next++
	p.served[c.addr]++
	p.mu.Unlock()
	st, err := c.cli.WatchCommands(ctx, in, opts...)
	if err != nil {
		return nil, err
	}
	return &recordingStream{ServerStreamingClient: st, rec: p.rec}, nil
}

// recordingStream записывает в журнал выдачи каждую команду, пришедшую в поток.
type recordingStream struct {
	grpc.ServerStreamingClient[routerv1.WatchCommandsResponse]
	rec *recorder
}

func (s *recordingStream) Recv() (*routerv1.WatchCommandsResponse, error) {
	resp, err := s.ServerStreamingClient.Recv()
	if err == nil && resp.GetCommand() != nil && s.rec != nil {
		s.rec.add(resp.GetCommand().GetCommandId())
	}
	return resp, err
}

// ReportResult — ответ роутера по кругу.
func (p *agentPool) ReportResult(ctx context.Context, in *routerv1.ReportResultRequest, opts ...grpc.CallOption) (*routerv1.ReportResultResponse, error) {
	var resp *routerv1.ReportResultResponse
	body := routerauth.Body{CommandID: in.GetCommandId(), Outcome: in.GetOutcome().String(), Message: in.GetMessage()}
	err := p.call(ctx, methodReport, body, func(c routerv1.RouterAgentServiceClient, ctx context.Context) error {
		var err error
		resp, err = c.ReportResult(ctx, in, opts...)
		return err
	})
	return resp, err
}

// call перебирает живые соединения по кругу, пока вызов не получит ответ не-Unavailable. Первая попытка идёт с
// заголовками эмулятора, каждая следующая — с новой подписью того же роутера и тела.
func (p *agentPool) call(ctx context.Context, method string, body routerauth.Body,
	fn func(routerv1.RouterAgentServiceClient, context.Context) error) error {
	p.mu.Lock()
	n := len(p.conns)
	if n == 0 {
		p.mu.Unlock()
		return status.Error(codes.Unavailable, "нет живых экземпляров")
	}
	start := p.next % n
	p.next++
	order := make([]*agentConn, 0, n)
	for i := 0; i < n; i++ {
		order = append(order, p.conns[(start+i)%n])
	}
	p.mu.Unlock()

	var err error
	for i, c := range order {
		p.mu.Lock()
		p.served[c.addr]++
		p.mu.Unlock()
		callCtx := ctx
		if i > 0 {
			p.mu.Lock()
			p.resign++
			p.mu.Unlock()
			md, _ := metadata.FromOutgoingContext(ctx)
			ids := md.Get("x-router-id")
			if len(ids) != 1 {
				return err
			}
			fresh, serr := emulator.SignMetadata(p.kr, routerauth.Call{FullMethod: method, RouterID: ids[0], Body: body}, time.Now())
			if serr != nil {
				return serr
			}
			callCtx = metadata.NewOutgoingContext(ctx, fresh)
		}
		err = fn(c.cli, callCtx)
		if status.Code(err) != codes.Unavailable {
			return err
		}
	}
	return err
}

// drop убирает экземпляр из флота (после Stop/Kill теста).
func (p *agentPool) drop(addr string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	kept := p.conns[:0]
	for _, c := range p.conns {
		if c.addr == addr {
			_ = c.conn.Close()
			continue
		}
		kept = append(kept, c)
	}
	p.conns = kept
}

// servedBy — число вызовов по адресу экземпляра (проверка, что флот обращается к обоим).
func (p *agentPool) servedBy(addr string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.served[addr]
}

// fleetHandle — флот эмулятора против нескольких экземпляров.
type fleetHandle struct {
	pool *agentPool
}

// startMultiFleet запускает флот против адресов экземпляров; журнал выдачи (может быть nil) и остановка — t.Cleanup.
func startMultiFleet(t *testing.T, addrs []string, set emulator.Settings, rec *recorder) *fleetHandle {
	t.Helper()
	pool := &agentPool{served: map[string]int{}, rec: rec, kr: stk.keyring()}
	for _, a := range addrs {
		conn, err := grpc.NewClient("dns:///"+a, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("клиент флота к %s: %v", a, err)
		}
		pool.conns = append(pool.conns, &agentConn{addr: a, conn: conn, cli: routerv1.NewRouterAgentServiceClient(conn)})
	}
	t.Cleanup(func() {
		for _, c := range pool.conns {
			_ = c.conn.Close()
		}
	})
	fleet, err := emulator.NewFleet(pool, stk.keyring(), set, nil, nil)
	if err != nil {
		t.Fatalf("флот: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = fleet.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return &fleetHandle{pool: pool}
}

// dialAgent — клиент RouterAgentService к экземпляру для прямых вызовов (поздний ответ, T029).
func dialAgent(t *testing.T, addr string) routerv1.RouterAgentServiceClient {
	t.Helper()
	conn, err := grpc.NewClient("dns:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("клиент агента: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return routerv1.NewRouterAgentServiceClient(conn)
}

// signedRouterCtx — контекст вызова роутера с подписью (как у эмулятора), для вызовов без флота.
func signedRouterCtx(t *testing.T, ctx context.Context, method, routerID string, body routerauth.Body) context.Context {
	t.Helper()
	md, err := emulator.SignMetadata(stk.keyring(), routerauth.Call{FullMethod: method, RouterID: routerID, Body: body}, time.Now())
	if err != nil {
		t.Fatalf("подпись вызова: %v", err)
	}
	return metadata.NewOutgoingContext(ctx, md)
}

// counterSum — сумма значений счётчика по всем меткам в реестре экземпляра.
func counterSum(t *testing.T, m *observability.Metrics, name string) float64 {
	t.Helper()
	if m == nil {
		t.Fatalf("у экземпляра нет реестра метрик")
	}
	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("чтение метрик: %v", err)
	}
	var sum float64
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, mt := range mf.GetMetric() {
			sum += mt.GetCounter().GetValue()
		}
	}
	return sum
}

// stuckLine — строка command_stuck из журнала экземпляра.
type stuckLine struct {
	instance  string
	eventID   string
	commandID string
}

// stuckLines разбирает строки журнала экземпляра и отбирает event = command_stuck.
func stuckLines(instance string, lines []string) []stuckLine {
	var out []stuckLine
	for _, line := range lines {
		var rec struct {
			Event     string `json:"event"`
			EventID   string `json:"event_id"`
			CommandID string `json:"command_id"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			continue
		}
		if rec.Event == "command_stuck" {
			out = append(out, stuckLine{instance: instance, eventID: rec.EventID, commandID: rec.CommandID})
		}
	}
	return out
}

// stuckLogs читает строки command_stuck из журналов экземпляров (JSON, по одной строке).
func stuckLogs(instances map[string]*instance) []stuckLine {
	var out []stuckLine
	for name, inst := range instances {
		out = append(out, stuckLines(name, inst.Logs())...)
	}
	return out
}

// blockingEventLog — журнал событий экземпляра для T029: в точке остановки ждёт отмены контекста публикации
// (экземпляр закрывают Kill, публикация при этом не подтверждается).
//   - beforeWrite: строка не пишется;
//   - afterWrite: строка пишется, подтверждения нет.
type blockingEventLog struct {
	inner      port.EventLog
	afterWrite bool
	hit        chan string // идентификатор события, на котором остановлен экземпляр
	once       sync.Once
}

// WriteStuck — пишет строку (после записи — блокировка) либо блокирует до записи.
func (b *blockingEventLog) WriteStuck(ctx context.Context, ev model.Event) error {
	first := false
	b.once.Do(func() { first = true })
	if !first {
		return b.inner.WriteStuck(ctx, ev)
	}
	if b.afterWrite {
		if err := b.inner.WriteStuck(ctx, ev); err != nil {
			return err
		}
	}
	b.hit <- ev.ID
	<-ctx.Done()
	return ctx.Err()
}

// newBlockingEventLog — обёртка для startInstance: hit с буфером, чтобы публикация не ждала чтения теста.
func newBlockingEventLog(afterWrite bool) (*blockingEventLog, func(port.EventLog) port.EventLog) {
	b := &blockingEventLog{afterWrite: afterWrite, hit: make(chan string, 1)}
	return b, func(inner port.EventLog) port.EventLog {
		b.inner = inner
		return b
	}
}
