package grpc

import (
	"context"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/adapter/in/grpc/auth"
	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
)

// agentHandler — RouterAgentService. Идентификатор роутера берётся только из проверенной подписи (auth).
type agentHandler struct {
	routerv1.UnimplementedRouterAgentServiceServer
	svc    Agent
	logger *slog.Logger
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
