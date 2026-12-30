package grpc

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
)

// errorDomain — домен google.rpc.ErrorInfo для причин создания (ADR-0027).
const errorDomain = "router-manager.iotplatform"

// Причины в ErrorInfo.Reason при CreateCommand.
const (
	reasonNotCreated    = "COMMAND_NOT_CREATED"
	reasonResultUnknown = "RESULT_UNKNOWN"
)

// toStatus переводит ошибку домена в статус gRPC по таблице «Ошибки» plan.md. Текст клиенту — короткий,
// без SQL и имён типов; неизвестная ошибка — INTERNAL, её текст — в журнал.
func toStatus(ctx context.Context, logger *slog.Logger, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, model.ErrInvalidArgument):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, model.ErrNotFound):
		return status.Error(codes.NotFound, "команда не найдена")
	case errors.Is(err, model.ErrCommandNotIssued):
		return status.Error(codes.FailedPrecondition, "command not issued")
	case errors.Is(err, model.ErrAlreadyIssued):
		return status.Error(codes.FailedPrecondition, "command already issued")
	case errors.Is(err, model.ErrStorageUnavailable),
		errors.Is(err, model.ErrCommandNotCreated),
		errors.Is(err, model.ErrResultUnknown):
		return status.Error(codes.Unavailable, "storage unavailable")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "deadline exceeded")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "canceled")
	}
	logger.ErrorContext(ctx, "необработанная ошибка вызова", slog.String("error", err.Error()))
	return status.Error(codes.Internal, "internal error")
}

// withReason добавляет ErrorInfo с причиной к статусу с кодом и коротким текстом.
func withReason(code codes.Code, msg, reason string) error {
	st, err := status.New(code, msg).WithDetails(&errdetails.ErrorInfo{Reason: reason, Domain: errorDomain})
	if err != nil {
		return status.Error(code, msg)
	}
	return st.Err()
}

// commandTypeIn — тип из контракта; UNSPECIFIED и неизвестное дают пустой тип, домен отклонит его как INVALID_ARGUMENT.
func commandTypeIn(t routerv1.CommandType) model.CommandType {
	switch t {
	case routerv1.CommandType_COMMAND_TYPE_REBOOT:
		return model.TypeReboot
	case routerv1.CommandType_COMMAND_TYPE_UPDATE_AGENT:
		return model.TypeUpdateAgent
	}
	return ""
}

// outcomeIn — итог роутера; UNSPECIFIED даёт пустой итог, домен отклонит его как INVALID_ARGUMENT.
func outcomeIn(o routerv1.CommandOutcome) model.Outcome {
	switch o {
	case routerv1.CommandOutcome_COMMAND_OUTCOME_SUCCESS:
		return model.OutcomeSuccess
	case routerv1.CommandOutcome_COMMAND_OUTCOME_FAILED:
		return model.OutcomeFailed
	}
	return ""
}

func commandTypeOut(t model.CommandType) routerv1.CommandType {
	switch t {
	case model.TypeReboot:
		return routerv1.CommandType_COMMAND_TYPE_REBOOT
	case model.TypeUpdateAgent:
		return routerv1.CommandType_COMMAND_TYPE_UPDATE_AGENT
	}
	return routerv1.CommandType_COMMAND_TYPE_UNSPECIFIED
}

func statusOut(s model.Status) routerv1.CommandStatus {
	switch s {
	case model.StatusNew:
		return routerv1.CommandStatus_COMMAND_STATUS_NEW
	case model.StatusSent:
		return routerv1.CommandStatus_COMMAND_STATUS_SENT
	case model.StatusSuccess:
		return routerv1.CommandStatus_COMMAND_STATUS_SUCCESS
	case model.StatusFailed:
		return routerv1.CommandStatus_COMMAND_STATUS_FAILED
	case model.StatusCancelled:
		return routerv1.CommandStatus_COMMAND_STATUS_CANCELLED
	}
	return routerv1.CommandStatus_COMMAND_STATUS_UNSPECIFIED
}

func failureOut(r model.FailureReason) routerv1.FailureReason {
	switch r {
	case model.FailureRouterFailed:
		return routerv1.FailureReason_FAILURE_REASON_ROUTER_FAILED
	case model.FailureTimeout:
		return routerv1.FailureReason_FAILURE_REASON_TIMEOUT
	}
	return routerv1.FailureReason_FAILURE_REASON_UNSPECIFIED
}

// tsOut — отметка времени; нулевое время (ещё не наступило) — отсутствующее поле.
func tsOut(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

// commandOut — команда для администратора.
func commandOut(c model.Command) *routerv1.Command {
	return &routerv1.Command{
		CommandId:     c.ID,
		RouterId:      c.RouterID,
		Type:          commandTypeOut(c.Type),
		Params:        c.Params,
		Status:        statusOut(c.Status),
		FailureReason: failureOut(c.FailureReason),
		ResultMessage: c.ResultMessage,
		CreatedAt:     tsOut(c.CreatedAt),
		SentAt:        tsOut(c.SentAt),
		FinishedAt:    tsOut(c.FinishedAt),
	}
}

// routerCommandOut — команда в том виде, в каком её получает роутер.
func routerCommandOut(c model.Command) *routerv1.RouterCommand {
	return &routerv1.RouterCommand{
		CommandId: c.ID,
		Type:      commandTypeOut(c.Type),
		Params:    c.Params,
		CreatedAt: tsOut(c.CreatedAt),
	}
}
