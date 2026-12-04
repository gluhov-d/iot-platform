//go:build integration

package it

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gluhov-d/iot-platform/services/router-manager/emulator"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/port"
	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
)

// Сквозной путь команды (FR-004, FR-005, FR-007, FR-026): CreateCommand → роутер-эмулятор → GetCommand.

// waitStatus опрашивает GetCommand, пока статус не станет want (или срок истечёт), и возвращает последнюю команду.
func waitStatus(t *testing.T, cli routerv1.RouterAdminServiceClient, tok, commandID string, want routerv1.CommandStatus) *routerv1.Command {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	var last *routerv1.Command
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(withToken(context.Background(), tok), 5*time.Second)
		resp, err := cli.GetCommand(ctx, &routerv1.GetCommandRequest{CommandId: commandID})
		cancel()
		if err != nil {
			t.Fatalf("GetCommand: %v", err)
		}
		last = resp.GetCommand()
		if last.GetStatus() == want {
			return last
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("команда %s: статус %v, ожидался %v", commandID, last.GetStatus(), want)
	return nil
}

// createReq — запрос CreateCommand для роутера router с новым request_id.
func createReq(router string) *routerv1.CreateCommandRequest {
	return &routerv1.CreateCommandRequest{
		RouterId:  router,
		Type:      routerv1.CommandType_COMMAND_TYPE_REBOOT,
		RequestId: uuid.NewString(),
	}
}

// okFleet — один роутер эмулятора без отказов и молчания; опрос частый, исполнение короткое.
func okFleet(prefix string) emulator.Settings {
	return emulator.Settings{CallTimeout: 5 * time.Second,
		Routers:      1,
		Prefix:       prefix,
		PollInterval: 50 * time.Millisecond,
		ExecDelay:    10 * time.Millisecond,
		Seed:         1,
	}
}

func TestCommandReachesSuccess(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	cli := dialAdmin(t, inst.Addr())
	startFleet(t, inst.Addr(), okFleet("t28a-"))

	tok := clientToken(t, "router-manager-consumer")
	ctx, cancel := context.WithTimeout(withToken(context.Background(), tok), 5*time.Second)
	defer cancel()
	resp, err := cli.CreateCommand(ctx, createReq("t28a-1"))
	if err != nil {
		t.Fatalf("CreateCommand: %v", err)
	}
	if !resp.GetCreated() {
		t.Fatalf("created = false для новой команды")
	}
	id := resp.GetCommand().GetCommandId()
	got := waitStatus(t, cli, tok, id, routerv1.CommandStatus_COMMAND_STATUS_SUCCESS)
	if got.GetFinishedAt() == nil {
		t.Errorf("finished_at пуст у команды в статусе SUCCESS")
	}
	if got.GetRouterId() != "t28a-1" {
		t.Errorf("router_id = %q, ожидался t28a-1", got.GetRouterId())
	}
}

func TestRouterFailureMarksFailed(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	cli := dialAdmin(t, inst.Addr())
	set := okFleet("t28b-")
	set.FailureRate = 1.0
	startFleet(t, inst.Addr(), set)

	tok := clientToken(t, "router-manager-consumer")
	ctx, cancel := context.WithTimeout(withToken(context.Background(), tok), 5*time.Second)
	defer cancel()
	resp, err := cli.CreateCommand(ctx, createReq("t28b-1"))
	if err != nil {
		t.Fatalf("CreateCommand: %v", err)
	}
	got := waitStatus(t, cli, tok, resp.GetCommand().GetCommandId(), routerv1.CommandStatus_COMMAND_STATUS_FAILED)
	if got.GetFailureReason() != routerv1.FailureReason_FAILURE_REASON_ROUTER_FAILED {
		t.Errorf("failure_reason = %v, ожидался ROUTER_FAILED", got.GetFailureReason())
	}
	if got.GetResultMessage() == "" {
		t.Errorf("result_message пуст: роутер сообщил текст отказа")
	}
}

func TestCreateRetryAfterCompletion(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	cli := dialAdmin(t, inst.Addr())
	startFleet(t, inst.Addr(), okFleet("t28c-"))

	tok := clientToken(t, "router-manager-consumer")
	ctx, cancel := context.WithTimeout(withToken(context.Background(), tok), 5*time.Second)
	defer cancel()
	req := createReq("t28c-1")
	first, err := cli.CreateCommand(ctx, req)
	if err != nil {
		t.Fatalf("первое создание: %v", err)
	}
	id := first.GetCommand().GetCommandId()
	waitStatus(t, cli, tok, id, routerv1.CommandStatus_COMMAND_STATUS_SUCCESS)

	again, err := cli.CreateCommand(ctx, req)
	if err != nil {
		t.Fatalf("повтор создания: %v", err)
	}
	if again.GetCreated() {
		t.Errorf("повтор: created = true, ожидалось false")
	}
	if again.GetCommand().GetStatus() != routerv1.CommandStatus_COMMAND_STATUS_SUCCESS {
		t.Errorf("повтор: статус %v, ожидался SUCCESS", again.GetCommand().GetStatus())
	}
	if again.GetCommand().GetCommandId() != id {
		t.Errorf("повтор вернул другую команду: %s, ожидалась %s", again.GetCommand().GetCommandId(), id)
	}
	if n := dbCount(t, "SELECT count(*) FROM router_commands WHERE router_id = $1 AND request_id = $2", "t28c-1", req.GetRequestId()); n != 1 {
		t.Errorf("строк команды в базе = %d, ожидалась 1", n)
	}
}

func TestCreateRetryAfterUnknownResult(t *testing.T) {
	// Обёртка хранилища: первый Create фиксирует строку, затем отвечает ошибкой только после срока вызова (R24).
	armed := make(chan struct{}, 1)
	armed <- struct{}{}
	inst := startInstance(t, instanceOpts{
		storeWrap: func(inner port.CommandStore) port.CommandStore {
			return &delayAfterCommit{CommandStore: inner, armed: armed}
		},
	})
	cli := dialAdmin(t, inst.Addr())

	tok := clientToken(t, "router-manager-consumer")
	ctx, cancel := context.WithTimeout(withToken(context.Background(), tok), 10*time.Second)
	defer cancel()
	req := createReq("t28d-1")

	_, err := cli.CreateCommand(ctx, req)
	if err == nil {
		t.Fatal("первое создание: ожидалась ошибка RESULT_UNKNOWN")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.Unavailable && st.Code() != codes.DeadlineExceeded {
		t.Errorf("код = %v, ожидался UNAVAILABLE или DEADLINE_EXCEEDED", st.Code())
	}
	if reason := errorInfoReason(st); reason != "RESULT_UNKNOWN" {
		t.Errorf("причина = %q, ожидалась RESULT_UNKNOWN", reason)
	}
	if n := dbCount(t, "SELECT count(*) FROM router_commands WHERE router_id = $1 AND request_id = $2", "t28d-1", req.GetRequestId()); n != 1 {
		t.Fatalf("после RESULT_UNKNOWN строк в базе = %d, ожидалась 1 (запись зафиксирована)", n)
	}

	// Повтор с тем же request_id: та же команда, created = false, строка одна.
	again, err := cli.CreateCommand(ctx, req)
	if err != nil {
		t.Fatalf("повтор: %v", err)
	}
	if again.GetCreated() {
		t.Errorf("повтор: created = true, ожидалось false")
	}
	if again.GetCommand().GetCommandId() == "" {
		t.Errorf("повтор: пустой command_id")
	}
	if n := dbCount(t, "SELECT count(*) FROM router_commands WHERE router_id = $1 AND request_id = $2", "t28d-1", req.GetRequestId()); n != 1 {
		t.Errorf("после повтора строк = %d, ожидалась 1", n)
	}
}

// errorInfoReason возвращает Reason из google.rpc.ErrorInfo статуса или пустую строку.
func errorInfoReason(st *status.Status) string {
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok {
			return info.GetReason()
		}
	}
	return ""
}

// delayAfterCommit — обёртка хранилища: первый Create фиксирует строку, затем ждёт конца срока вызова и отвечает ошибкой.
type delayAfterCommit struct {
	port.CommandStore
	armed chan struct{}
}

var errDelayed = errors.New("ответ задержан после фиксации (тест)")

func (d *delayAfterCommit) Create(ctx context.Context, cmd model.Command) (model.Command, bool, error) {
	select {
	case <-d.armed:
	default:
		return d.CommandStore.Create(ctx, cmd)
	}
	if _, _, err := d.CommandStore.Create(ctx, cmd); err != nil {
		return model.Command{}, false, err
	}
	// Ответ задержан дольше срока вызова: строка уже зафиксирована, клиент получает RESULT_UNKNOWN.
	<-ctx.Done()
	return model.Command{}, false, errDelayed
}
