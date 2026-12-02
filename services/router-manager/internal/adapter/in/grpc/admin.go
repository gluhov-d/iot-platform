package grpc

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/adapter/in/grpc/auth"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/service"
	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
)

// Admin — то, что RouterAdminService берёт у домена (реализация — service.CommandService).
type Admin interface {
	Create(ctx context.Context, in model.NewCommand) (model.Command, bool, error)
	Get(ctx context.Context, commandID string) (model.Command, error)
}

// Agent — то, что RouterAgentService берёт у домена (реализация — service.CommandService).
type Agent interface {
	Poll(ctx context.Context, routerID string) (service.PollResult, error)
	Report(ctx context.Context, routerID, commandID string, out model.Outcome, msg string) (model.Command, bool, error)
}

// adminHandler — RouterAdminService: перевод контракта в домен и ошибок домена в коды gRPC.
type adminHandler struct {
	routerv1.UnimplementedRouterAdminServiceServer
	svc    Admin
	logger *slog.Logger
}

// CreateCommand сохраняет команду и отвечает только после фиксации; ошибка записи несёт ErrorInfo с причиной.
func (h *adminHandler) CreateCommand(ctx context.Context, req *routerv1.CreateCommandRequest) (*routerv1.CreateCommandResponse, error) {
	// created_by — client_id сервисного токена (data-model.md). Перехватчик его кладёт; пустой — отказ до записи.
	clientID, ok := auth.ClientIDFromContext(ctx)
	if !ok {
		h.logger.ErrorContext(ctx, "нет client_id сервисного токена при создании команды", "method", "CreateCommand")
		return nil, status.Error(codes.Internal, "internal error")
	}
	in := model.NewCommand{
		RouterID:  req.GetRouterId(),
		Type:      commandTypeIn(req.GetType()),
		Params:    req.GetParams(),
		RequestID: req.GetRequestId(),
		CreatedBy: clientID,
	}
	saved, created, err := h.svc.Create(ctx, in)
	if err != nil {
		return nil, createStatus(ctx, h.logger, err)
	}
	return &routerv1.CreateCommandResponse{Command: commandOut(saved), Created: created}, nil
}

// GetCommand возвращает текущее состояние команды; чужая или несуществующая — NOT_FOUND.
func (h *adminHandler) GetCommand(ctx context.Context, req *routerv1.GetCommandRequest) (*routerv1.GetCommandResponse, error) {
	cmd, err := h.svc.Get(ctx, req.GetCommandId())
	if err != nil {
		return nil, toStatus(ctx, h.logger, err)
	}
	return &routerv1.GetCommandResponse{Command: commandOut(cmd)}, nil
}

// createStatus различает подтверждённый откат и неизвестный результат записи (ADR-0027).
// Неизвестный результат при истёкшем сроке вызова — DEADLINE_EXCEEDED, иначе UNAVAILABLE.
func createStatus(ctx context.Context, logger *slog.Logger, err error) error {
	switch {
	case errors.Is(err, model.ErrCommandNotCreated):
		return withReason(codes.Unavailable, "storage unavailable", reasonNotCreated)
	case errors.Is(err, model.ErrResultUnknown):
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return withReason(codes.DeadlineExceeded, "deadline exceeded", reasonResultUnknown)
		}
		return withReason(codes.Unavailable, "storage unavailable", reasonResultUnknown)
	}
	return toStatus(ctx, logger, err)
}
