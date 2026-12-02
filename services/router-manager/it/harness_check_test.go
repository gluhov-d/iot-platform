//go:build integration

package it

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
)

// Проверки самого каркаса: токены Keycloak принимаются сервисом, два экземпляра видят одни данные, пауза Redis
// снимается. Сквозные сценарии — в full_path_test.go и следующих файлах.

func TestHarnessIssuesTokensAcceptedByService(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	cli := dialAdmin(t, inst.Addr())

	for _, client := range []string{"router-manager-consumer", "router-manager-reader"} {
		tok := clientToken(t, client)
		if tok == "" {
			t.Fatalf("%s: пустой токен", client)
		}
		ctx, cancel := context.WithTimeout(withToken(context.Background(), tok), 5*time.Second)
		_, err := cli.GetCommand(ctx, &routerv1.GetCommandRequest{CommandId: "00000000-0000-7000-8000-000000000000"})
		cancel()
		// Токен принят: команды нет — NOT_FOUND; отказ аутентификации означал бы UNAUTHENTICATED.
		if st, _ := status.FromError(err); st.Code() != codes.NotFound {
			t.Errorf("%s: GetCommand код %v, ожидался NOT_FOUND (токен принят)", client, st.Code())
		}
	}
	if tok := userToken(t); tok == "" {
		t.Fatal("пользовательский токен пуст")
	}
}

func TestHarnessTwoInstancesShareData(t *testing.T) {
	first := startInstance(t, instanceOpts{})
	second := startInstance(t, instanceOpts{})
	tok := clientToken(t, "router-manager-consumer")

	ctx, cancel := context.WithTimeout(withToken(context.Background(), tok), 5*time.Second)
	defer cancel()
	created, err := dialAdmin(t, first.Addr()).CreateCommand(ctx, createReq("harness-two-1"))
	if err != nil {
		t.Fatalf("создание на первом экземпляре: %v", err)
	}
	got, err := dialAdmin(t, second.Addr()).GetCommand(ctx, &routerv1.GetCommandRequest{
		CommandId: created.GetCommand().GetCommandId(),
	})
	if err != nil {
		t.Fatalf("чтение на втором экземпляре: %v", err)
	}
	if got.GetCommand().GetCommandId() != created.GetCommand().GetCommandId() {
		t.Errorf("второй экземпляр вернул другую команду")
	}
}

func TestHarnessRedisPauseAndUnpause(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	cli := dialAdmin(t, inst.Addr())
	tok := clientToken(t, "router-manager-consumer")

	redisPause(t)
	redisUnpause(t)

	ctx, cancel := context.WithTimeout(withToken(context.Background(), tok), 5*time.Second)
	defer cancel()
	if _, err := cli.CreateCommand(ctx, createReq("harness-pause-1")); err != nil {
		t.Fatalf("создание после снятия паузы Redis: %v", err)
	}
}
