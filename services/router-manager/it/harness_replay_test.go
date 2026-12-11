//go:build integration

package it

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/observability"
)

// Обвязка сценариев согласованности одноразовости подписи между экземплярами (T061, FR-018, R27): обрыв Redis
// только у одного экземпляра. Общие Redis-мастер и Sentinel остаются исправными; экземпляр без обрыва ходит к Redis
// обычным путём.

// errRedisCut — ошибка соединения с Redis у экземпляра, у которого обрыв поднят.
var errRedisCut = errors.New("обрыв Redis у экземпляра (тест)")

// redisCut — переключатель обрыва Redis для одного экземпляра. Поднят — новые соединения с мастером не
// устанавливаются, открытые соединения экземпляра отдают ошибку на чтение и запись (пул go-redis их держит).
type redisCut struct {
	down atomic.Bool
}

// Cut поднимает обрыв.
func (c *redisCut) Cut() { c.down.Store(true) }

// Restore снимает обрыв.
func (c *redisCut) Restore() { c.down.Store(false) }

// wrap оборачивает соединение с мастером: при обрыве чтение и запись возвращают ошибку.
func (c *redisCut) wrap(conn net.Conn) net.Conn {
	return &cutConn{Conn: conn, cut: c}
}

// cutConn — соединение, которое обрыв Redis экземпляра выводит из строя.
type cutConn struct {
	net.Conn
	cut *redisCut
}

func (c *cutConn) Read(b []byte) (int, error) {
	if c.cut.down.Load() {
		return 0, errRedisCut
	}
	return c.Conn.Read(b)
}

func (c *cutConn) Write(b []byte) (int, error) {
	if c.cut.down.Load() {
		return 0, errRedisCut
	}
	return c.Conn.Write(b)
}

// dialerCut — диалер экземпляра с обрывом: адрес мастера (имя из Sentinel) отказывает, пока обрыв поднят,
// и оборачивает установленные соединения. Sentinel и остальные адреса идут через общий диалер стенда.
func (s *stack) dialerCut(cut *redisCut) func(ctx context.Context, network, addr string) (net.Conn, error) {
	base := s.dialer()
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr != redisMasterAlias+":6379" {
			return base(ctx, network, addr)
		}
		if cut.down.Load() {
			return nil, errRedisCut
		}
		conn, err := base(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return cut.wrap(conn), nil
	}
}

// expectReplayRefused — повтор подписи на экземпляре должен отказать UNAUTHENTICATED (who — кто именно, для текста).
func expectReplayRefused(t *testing.T, who string, cli routerv1.RouterAgentServiceClient, md metadata.MD) {
	t.Helper()
	_, err := p6cPollMD(cli, md)
	if err == nil {
		t.Errorf("повтор подписи принят %s (ожидалось UNAUTHENTICATED)", who)
		return
	}
	if st, _ := status.FromError(err); st.Code() != codes.Unauthenticated {
		t.Errorf("повтор подписи %s отклонён кодом %v (ожидалось UNAUTHENTICATED)", who, st.Code())
	}
}

// expectSignedAccepted — первый вызов с подписью на экземпляре должен пройти.
func expectSignedAccepted(t *testing.T, who string, cli routerv1.RouterAgentServiceClient, md metadata.MD) {
	t.Helper()
	if _, err := p6cPollMD(cli, md); err != nil {
		t.Fatalf("подписанный опрос %s: %v", who, err)
	}
}

// replayChecks — значение router_manager_replay_checks_total с метками store и result (реестр экземпляра).
func replayChecks(t *testing.T, m *observability.Metrics, store, result string) float64 {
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
		if mf.GetName() != "router_manager_replay_checks_total" {
			continue
		}
		for _, mt := range mf.GetMetric() {
			var gotStore, gotResult string
			for _, lp := range mt.GetLabel() {
				switch lp.GetName() {
				case "store":
					gotStore = lp.GetValue()
				case "result":
					gotResult = lp.GetValue()
				}
			}
			if gotStore == store && gotResult == result {
				sum += mt.GetCounter().GetValue()
			}
		}
	}
	return sum
}

// waitRedisReady ждёт, пока общий Redis начнёт отвечать после снятия паузы (ping; команды записи не посылаются).
func waitRedisReady(t *testing.T) {
	t.Helper()
	c := p6cRedisDirect(t)
	deadline := time.Now().Add(30 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := c.Ping(ctx).Err()
		cancel()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Redis не готов после снятия паузы: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}
