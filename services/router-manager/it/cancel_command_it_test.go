//go:build integration

package it

import (
	"context"
	"sync"
	"testing"
	"time"

	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// T013: read-by-idempotency-key и отмена NEW по реальному gRPC.
// Контракт-кандидат: FindCommandByRequestIdRequest{router_id, request_id},
// FindCommandByRequestIdResponse{command}; CancelCommandRequest{command_id},
// CancelCommandResponse{status}. CANCELLED — новый терминальный CommandStatus.

func TestFindCommandByRequestIdReturnsCreatedCommandAndSupportsRetry(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	admin := dialAdmin(t, inst.Addr())
	tok := clientToken(t, "router-manager-consumer")
	router := p6cRouterID("cancel-find")
	req := createReq(router)
	ctx, cancel := context.WithTimeout(withToken(context.Background(), tok), 5*time.Second)
	defer cancel()
	created, err := admin.CreateCommand(ctx, req)
	if err != nil {
		t.Fatalf("CreateCommand: %v", err)
	}

	find := func() (*routerv1.FindCommandByRequestIdResponse, error) {
		c, done := context.WithTimeout(withToken(context.Background(), tok), 5*time.Second)
		defer done()
		return admin.FindCommandByRequestId(c, &routerv1.FindCommandByRequestIdRequest{RouterId: router, RequestId: req.GetRequestId()})
	}
	got, err := find()
	if err != nil {
		t.Fatalf("FindCommandByRequestId: %v", err)
	}
	if got.GetCommand().GetCommandId() != created.GetCommand().GetCommandId() || got.GetCommand().GetStatus() != routerv1.CommandStatus_COMMAND_STATUS_NEW {
		t.Fatalf("lookup = (%s, %v), ожидалась созданная NEW команда (%s)", got.GetCommand().GetCommandId(), got.GetCommand().GetStatus(), created.GetCommand().GetCommandId())
	}
	again, err := find()
	if err != nil || again.GetCommand().GetCommandId() != got.GetCommand().GetCommandId() {
		t.Fatalf("повтор lookup: command=%v err=%v", again, err)
	}
}

func TestFindCommandByRequestIdRejectsUnsuitableJWTs(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	admin := dialAdmin(t, inst.Addr())
	router := p6cRouterID("find-auth")
	req := createReq(router)
	ctx, cancel := p6cAdminCtx(clientToken(t, "router-manager-consumer"))
	_, err := admin.CreateCommand(ctx, req)
	cancel()
	if err != nil {
		t.Fatalf("CreateCommand: %v", err)
	}
	tests := []struct {
		name  string
		token string
		want  codes.Code
	}{
		{"no token", "", codes.Unauthenticated},
		{"wrong audience", clientToken(t, "device-service-consumer"), codes.Unauthenticated},
		{"user token", userToken(t), codes.PermissionDenied},
		{"consumer has read and write", clientToken(t, "router-manager-consumer"), codes.OK},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if tc.token != "" {
				ctx = withToken(ctx, tc.token)
			}
			_, err := admin.FindCommandByRequestId(ctx, &routerv1.FindCommandByRequestIdRequest{
				RouterId: router, RequestId: req.GetRequestId(),
			})
			if status.Code(err) != tc.want {
				t.Fatalf("код = %v, ожидался %v (err=%v)", status.Code(err), tc.want, err)
			}
		})
	}
}

func TestFindCommandByRequestIdUnknownReturnsNotFound(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	admin := dialAdmin(t, inst.Addr())
	ctx, cancel := context.WithTimeout(withToken(context.Background(), clientToken(t, "router-manager-reader")), 5*time.Second)
	defer cancel()
	_, err := admin.FindCommandByRequestId(ctx, &routerv1.FindCommandByRequestIdRequest{RouterId: p6cRouterID("cancel-missing"), RequestId: "unknown-" + randToken(8)})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("код lookup неизвестной команды = %v, ожидался NOT_FOUND (err=%v)", status.Code(err), err)
	}
}

func TestCancelCommandIsIdempotentAndUnknownIsNotFound(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	admin := dialAdmin(t, inst.Addr())
	tok := clientToken(t, "router-manager-consumer")
	router := p6cRouterID("cancel-repeat")
	created := p6cCreate(t, admin, tok, router)
	id := created.GetCommand().GetCommandId()
	cancelCall := func(commandID string) (*routerv1.CancelCommandResponse, error) {
		ctx, done := context.WithTimeout(withToken(context.Background(), tok), 5*time.Second)
		defer done()
		return admin.CancelCommand(ctx, &routerv1.CancelCommandRequest{CommandId: commandID})
	}
	first, err := cancelCall(id)
	if err != nil || first.GetStatus() != routerv1.CommandStatus_COMMAND_STATUS_CANCELLED {
		t.Fatalf("первая отмена: status=%v err=%v; ожидался CANCELLED", first.GetStatus(), err)
	}
	second, err := cancelCall(id)
	if err != nil || second.GetStatus() != routerv1.CommandStatus_COMMAND_STATUS_CANCELLED {
		t.Fatalf("повтор отмены: status=%v err=%v; повтор должен подтвердить CANCELLED", second.GetStatus(), err)
	}
	if n := dbCount(t, `SELECT count(*) FROM router_commands WHERE command_id::text=$1 AND status='CANCELLED'`, id); n != 1 {
		t.Fatalf("строк CANCELLED = %d, ожидалась 1", n)
	}
	_, err = cancelCall(p6cUnknownCommand)
	if status.Code(err) != codes.NotFound {
		t.Fatalf("отмена неизвестной команды: %v, ожидался NOT_FOUND", err)
	}
}

func TestCancelCommandRaceWithPollHasExactlyOneWinner(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	admin := dialAdmin(t, inst.Addr())
	agent := p6cDialAgent(t, inst.Addr())
	tok := clientToken(t, "router-manager-consumer")
	router := p6cRouterID("cancel-race")
	created := p6cCreate(t, admin, tok, router)
	id := created.GetCommand().GetCommandId()
	start := make(chan struct{})
	var wg sync.WaitGroup
	var poll *routerv1.PollCommandResponse
	var pollErr, cancelErr error
	var cancelled *routerv1.CancelCommandResponse
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		poll, pollErr = p6cPoll(t, agent, stk.keyring(), router)
	}()
	go func() {
		defer wg.Done()
		<-start
		ctx, done := context.WithTimeout(withToken(context.Background(), tok), 5*time.Second)
		defer done()
		cancelled, cancelErr = admin.CancelCommand(ctx, &routerv1.CancelCommandRequest{CommandId: id})
	}()
	close(start)
	wg.Wait()
	if pollErr != nil { t.Fatalf("PollCommand: %v", pollErr) }
	if cancelErr != nil && status.Code(cancelErr) != codes.FailedPrecondition && status.Code(cancelErr) != codes.Aborted {
		t.Fatalf("CancelCommand: %v; ожидался успех или конфликт проигравшего", cancelErr)
	}
	pollWon := poll.GetCommand() != nil && poll.GetCommand().GetCommandId() == id
	cancelWon := cancelErr == nil && cancelled.GetStatus() == routerv1.CommandStatus_COMMAND_STATUS_CANCELLED
	if pollWon == cancelWon {
		t.Fatalf("ожидался ровно один победитель: poll(command=%v), cancel(status=%v err=%v)", poll.GetCommand(), cancelled.GetStatus(), cancelErr)
	}
	want := "CANCELLED"
	if pollWon { want = "SENT" }
	if n := dbCount(t, `SELECT count(*) FROM router_commands WHERE command_id::text=$1 AND status=$2`, id, want); n != 1 {
		t.Fatalf("итоговая строка %s = %d, ожидалась ровно 1", want, n)
	}
}

func TestCancelCommandRaceWithWatchHasExactlyOneWinner(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	admin := dialAdmin(t, inst.Addr())
	tok := clientToken(t, "router-manager-consumer")
	router := p6cRouterID("cancel-watch-race")
	created := p6cCreate(t, admin, tok, router)
	id := created.GetCommand().GetCommandId()
	agent := p6cDialAgent(t, inst.Addr())
	watchCtx, stopWatch := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopWatch()
	watchCtx = signedRouterCtx(t, watchCtx, methodWatch, router, routerauth.Body{})

	start := make(chan struct{})
	cancelDone := make(chan struct {
		response *routerv1.CancelCommandResponse
		err      error
	}, 1)
	go func() {
		<-start
		ctx, done := context.WithTimeout(withToken(context.Background(), tok), 5*time.Second)
		defer done()
		response, err := admin.CancelCommand(ctx, &routerv1.CancelCommandRequest{CommandId: id})
		cancelDone <- struct {
			response *routerv1.CancelCommandResponse
			err      error
		}{response, err}
	}()
	type watchResult struct {
		commandID string
		err       error
	}
	watchDone := make(chan watchResult, 1)
	go func() {
		<-start
		stream, err := agent.WatchCommands(watchCtx, &routerv1.WatchCommandsRequest{})
		if err != nil {
			watchDone <- watchResult{err: err}
			return
		}
		response, err := stream.Recv()
		if err != nil {
			watchDone <- watchResult{err: err}
			return
		}
		watchDone <- watchResult{commandID: response.GetCommand().GetCommandId()}
	}()
	close(start)

	cancelResult := <-cancelDone
	cancelWon := cancelResult.err == nil && cancelResult.response.GetStatus() == routerv1.CommandStatus_COMMAND_STATUS_CANCELLED
	if cancelWon {
		stopWatch()
	}
	// Проигравшая отмена не обрывает Recv: дожидаемся ответа часов с текущим дедлайном и проверяем его.
	watch := <-watchDone
	stopWatch()
	commandID := watch.commandID
	watchWon := watch.err == nil && commandID == id
	if cancelResult.err != nil && status.Code(cancelResult.err) != codes.FailedPrecondition && status.Code(cancelResult.err) != codes.Aborted {
		t.Fatalf("CancelCommand: %v; ожидался успех или конфликт проигравшего", cancelResult.err)
	}
	if !cancelWon && watch.err != nil {
		t.Fatalf("WatchCommands Recv: %v; при проигрыше отмены команда должна прийти", watch.err)
	}
	if watchWon == cancelWon {
		t.Fatalf("ожидался ровно один победитель: watch command=%q err=%v, cancel status=%v err=%v", commandID, watch.err, cancelResult.response.GetStatus(), cancelResult.err)
	}
	want := "CANCELLED"
	if watchWon {
		want = "SENT"
	}
	if n := dbCount(t, `SELECT count(*) FROM router_commands WHERE command_id::text=$1 AND status=$2`, id, want); n != 1 {
		t.Fatalf("итоговая строка %s = %d, ожидалась ровно 1", want, n)
	}
}

func TestCancelCommandRejectsUnsuitableJWTs(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	admin := dialAdmin(t, inst.Addr())
	created := p6cCreate(t, admin, clientToken(t, "router-manager-consumer"), p6cRouterID("cancel-auth"))
	tests := []struct { name, token string; want codes.Code }{
		{"no token", "", codes.Unauthenticated},
		{"wrong audience", clientToken(t, "device-service-consumer"), codes.Unauthenticated},
		{"user token", userToken(t), codes.PermissionDenied},
		{"reader role", clientToken(t, "router-manager-reader"), codes.PermissionDenied},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if tc.token != "" { ctx = withToken(ctx, tc.token) }
			_, err := admin.CancelCommand(ctx, &routerv1.CancelCommandRequest{CommandId: created.GetCommand().GetCommandId()})
			if status.Code(err) != tc.want { t.Fatalf("код = %v, ожидался %v (err=%v)", status.Code(err), tc.want, err) }
		})
	}
}
