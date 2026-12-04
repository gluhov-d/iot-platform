package grpc

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/adapter/in/grpc/auth"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/service"
	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
)

// agentHandler — RouterAgentService. Идентификатор роутера берётся только из проверенной подписи (auth).
type agentHandler struct {
	routerv1.UnimplementedRouterAgentServiceServer
	svc    Agent
	logger *slog.Logger

	// Потоковая выдача (ADR-0028): watch == nil — WatchCommands не подключён.
	watch       Watcher
	wtel        WatchTelemetry
	maxStreams  int64
	maxDuration time.Duration
	streams     atomic.Int64
	// stopping отменяется в начале остановки сервера: потоки завершаются статусом OK.
	stopping context.Context
}

// Watcher — потоковая выдача домена (реализация — service.CommandService.Watch).
type Watcher interface {
	// Watch выдаёт команды роутера в send, пока ctx не отменён; отмена — штатная остановка (nil).
	Watch(ctx context.Context, routerID string, send func(model.Command) error) error
}

// WatchTelemetry — число открытых потоков для метрики router_manager_watch_streams (реализация — observability).
type WatchTelemetry interface {
	WatchStreamOpened()
	WatchStreamClosed()
}

type nopWatchTelemetry struct{}

func (nopWatchTelemetry) WatchStreamOpened() {}
func (nopWatchTelemetry) WatchStreamClosed() {}

// acquireStream занимает место под поток; false — предел потоков экземпляра исчерпан.
func (h *agentHandler) acquireStream() bool {
	for {
		n := h.streams.Load()
		if n >= h.maxStreams {
			return false
		}
		if h.streams.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

// routerOf достаёт router_id, который перехватчик подписи положил в контекст.
func routerOf(ctx context.Context) (string, error) {
	id, ok := auth.RouterIDFromContext(ctx)
	if !ok {
		return "", status.Error(codes.Unauthenticated, "unauthenticated")
	}
	return id, nil
}

// PollCommand выдаёт самую старую команду роутера; нет команды — ответ без поля command.
func (h *agentHandler) PollCommand(ctx context.Context, _ *routerv1.PollCommandRequest) (*routerv1.PollCommandResponse, error) {
	rid, err := routerOf(ctx)
	if err != nil {
		return nil, err
	}
	res, err := h.svc.Poll(ctx, rid)
	if err != nil {
		return nil, toStatus(ctx, h.logger, err)
	}
	resp := &routerv1.PollCommandResponse{MorePending: res.MorePending}
	if res.Command != nil {
		resp.Command = routerCommandOut(*res.Command)
	}
	return resp, nil
}

// ReportResult принимает итог выполнения; повтор и поздний ответ итог не меняют (applied = false).
func (h *agentHandler) ReportResult(ctx context.Context, req *routerv1.ReportResultRequest) (*routerv1.ReportResultResponse, error) {
	rid, err := routerOf(ctx)
	if err != nil {
		return nil, err
	}
	cmd, applied, err := h.svc.Report(ctx, rid, req.GetCommandId(), outcomeIn(req.GetOutcome()), req.GetMessage())
	if err != nil {
		return nil, toStatus(ctx, h.logger, err)
	}
	return &routerv1.ReportResultResponse{Status: statusOut(cmd.Status), Applied: applied}, nil
}

// WatchCommands — серверный поток команд роутера рядом с PollCommand (ADR-0028). Подпись проверена при открытии
// потоковым перехватчиком. Поток живёт не дольше ROUTER_WATCH_MAX_DURATION и завершается статусом OK: роутер
// подключается заново с новой подписью. Сверх ROUTER_WATCH_MAX_STREAMS — RESOURCE_EXHAUSTED: роутер возвращается к опросу.
// Команда, выданная потоку и не доставленная из-за обрыва, остаётся SENT: дальше FAILED (TIMEOUT), как у опроса.
func (h *agentHandler) WatchCommands(_ *routerv1.WatchCommandsRequest, stream grpc.ServerStreamingServer[routerv1.WatchCommandsResponse]) error {
	ctx := stream.Context()
	rid, err := routerOf(ctx)
	if err != nil {
		return err
	}
	if h.watch == nil {
		return status.Error(codes.Unimplemented, "watch is not available")
	}
	if !h.acquireStream() {
		return status.Error(codes.ResourceExhausted, "too many streams")
	}
	h.wtel.WatchStreamOpened()
	defer func() {
		h.streams.Add(-1)
		h.wtel.WatchStreamClosed()
	}()

	wctx, cancel := context.WithTimeout(ctx, h.maxDuration)
	defer cancel()
	if h.stopping != nil {
		defer context.AfterFunc(h.stopping, cancel)()
	}
	var sendErr error
	err = h.watch.Watch(wctx, rid, func(cmd model.Command) error {
		if e := stream.Send(&routerv1.WatchCommandsResponse{Command: routerCommandOut(cmd)}); e != nil {
			sendErr = e
			return e
		}
		return nil
	})
	switch {
	case sendErr != nil:
		return sendErr // обрыв потока: статус уже определён транспортом
	case err == nil:
		return nil
	case errors.Is(err, service.ErrWatchDisabled):
		return status.Error(codes.Unimplemented, "watch is not available")
	case wctx.Err() != nil && ctx.Err() == nil:
		return nil // вышел срок жизни потока — штатное завершение
	}
	return toStatus(ctx, h.logger, err)
}
