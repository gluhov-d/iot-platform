//go:build integration

package it

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/port"
	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

// T034 (FR-014, FR-023, R9): срок вызова доходит до хранилища; трасса опроса содержит спаны Redis и pgx
// под спаном сервера gRPC; traceId строки журнала совпадает с traceId спанов.

// p6cSlowStore — хранилище, которое не отвечает до конца срока контекста; запоминает срок, который увидело.
type p6cSlowStore struct {
	port.CommandStore
	seen chan time.Time
}

func (s *p6cSlowStore) IssueNext(ctx context.Context, routerID string) (*model.Command, bool, error) {
	if dl, ok := ctx.Deadline(); ok {
		select {
		case s.seen <- dl:
		default:
		}
	}
	<-ctx.Done()
	return nil, false, ctx.Err()
}

func TestDeadlineReachesStorage(t *testing.T) {
	seen := make(chan time.Time, 1)
	inst := startInstance(t, instanceOpts{storeWrap: func(inner port.CommandStore) port.CommandStore {
		return &p6cSlowStore{CommandStore: inner, seen: seen}
	}})
	cli := p6cDialAgent(t, inst.Addr())
	kr := stk.keyring()
	router := p6cRouterID("p6c34d")

	// Срок клиента 300 мс < ROUTER_REQUEST_TIMEOUT (2 с по умолчанию): срок вызова — меньшее из двух.
	const clientDeadline = 300 * time.Millisecond
	md := p6cSign(t, kr, p6cPollMethod, router, routerauth.Body{})
	ctx, cancel := p6cCtxWithin(md, clientDeadline)
	defer cancel()

	start := time.Now()
	_, err := cli.PollCommand(ctx, &routerv1.PollCommandRequest{})
	elapsed := time.Since(start)
	if st, _ := status.FromError(err); st.Code() != codes.DeadlineExceeded {
		t.Fatalf("код = %v, ожидался DEADLINE_EXCEEDED (%v)", st.Code(), err)
	}
	if limit := clientDeadline + 400*time.Millisecond; elapsed > limit {
		t.Errorf("отказ через %v, ожидался не позже %v (срок клиента + допуск)", elapsed, limit)
	}

	select {
	case dl := <-seen:
		// Хранилище видит срок вызова: не раньше срока клиента минус допуск и не позже срока клиента плюс допуск.
		if dl.Before(start.Add(clientDeadline-100*time.Millisecond)) || dl.After(start.Add(clientDeadline+100*time.Millisecond)) {
			t.Errorf("срок контекста в хранилище = %v от старта, ожидался около %v", dl.Sub(start), clientDeadline)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("хранилище не получило вызов")
	}
}

// p6cFindServerSpan — спан сервера gRPC вызова PollCommand: без родителя (входящей трассы нет).
func p6cFindServerSpan(t *testing.T, spans []p6cSpanSnap) p6cSpanSnap {
	t.Helper()
	for _, s := range spans {
		if strings.HasSuffix(s.name, "/PollCommand") && !s.parentValid {
			return s
		}
	}
	t.Fatalf("спан сервера PollCommand не найден среди %d спанов", len(spans))
	return p6cSpanSnap{}
}

func TestPollTraceHasRedisAndPostgresSpans(t *testing.T) {
	exp := p6cTracing()
	inst := startInstance(t, instanceOpts{})
	cli := p6cDialAgent(t, inst.Addr())
	kr := stk.keyring()
	router := p6cRouterID("p6c34t")

	// Промах кэша: роутер без записи «нет команды», Redis доступен.
	exp.Reset()
	if _, err := p6cPoll(t, cli, kr, router); err != nil {
		t.Fatalf("опрос: %v", err)
	}
	spans := p6cSpansOf(exp)
	server := p6cFindServerSpan(t, spans)

	// Установка соединения Redis (redis.dial) стартует вне вызова, со своим корневым спаном: в трассе вызова её нет.
	byID := make(map[string]p6cSpanSnap, len(spans))
	for _, s := range spans {
		byID[s.spanID] = s
	}
	// underServer: цепочка родителей ведёт к спану сервера того же traceId.
	underServer := func(s p6cSpanSnap) bool {
		cur := s
		for i := 0; i < 8 && cur.parentValid; i++ {
			if cur.parentID == server.spanID {
				return cur.traceID == server.traceID
			}
			next, ok := byID[cur.parentID]
			if !ok {
				return false
			}
			cur = next
		}
		return false
	}

	var redisN, pgxN, dialN int
	for _, s := range spans {
		switch {
		case strings.Contains(s.scope, "redisotel") && s.name == "redis.dial":
			dialN++
			continue
		case s.background:
			continue // подписка потоков стартует асинхронно относительно сброса экспортёра и вызову не принадлежит
		case strings.Contains(s.scope, "redisotel"):
			redisN++
		case strings.Contains(s.scope, "otelpgx"):
			pgxN++
		default:
			continue
		}
		if !underServer(s) {
			t.Errorf("спан %q (%s): не входит в трассу сервера (родитель %s, traceId %s)", s.name, s.scope, s.parentID, s.traceID)
		}
	}
	if redisN == 0 {
		t.Errorf("спанов Redis нет в трассе опроса")
	}
	if pgxN == 0 {
		t.Errorf("спанов pgx нет в трассе опроса")
	}
	t.Logf("трасса опроса: спанов Redis %d, pgx %d, установка соединения Redis (отдельная трасса) %d, всего %d",
		redisN, pgxN, dialN, len(spans))

	// Строка журнала того же вызова: Redis на паузе — ошибка кэша пишется с контекстом вызова.
	exp.Reset()
	redisPause(t)
	if _, err := p6cPoll(t, cli, kr, router); err != nil {
		redisUnpause(t)
		t.Fatalf("опрос на паузе Redis: %v", err)
	}
	redisUnpause(t)
	spans = p6cSpansOf(exp)
	server = p6cFindServerSpan(t, spans)
	want := server.traceID
	found := false
	for _, line := range inst.Logs() {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			continue
		}
		if rec["msg"] == "ошибка кэша" && rec["traceId"] == want {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("строки журнала «ошибка кэша» с traceId %s нет", want)
	}
}
