package grpc

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Telemetry — то, что перехватчики сообщают наблюдаемости (реализация — internal/observability).
type Telemetry interface {
	// ObserveCall — завершённый вызов: полное имя метода, имя кода gRPC, время обработки.
	ObserveCall(fullMethod, code string, d time.Duration)
	// AuthFailure — отказ проверки вызывающего по причине (unauthenticated, permission_denied).
	AuthFailure(reason string)
}

// Причины отказа проверки вызывающего (метка reason).
const (
	reasonUnauthenticated  = "unauthenticated"
	reasonPermissionDenied = "permission_denied"
)

type nopTelemetry struct{}

func (nopTelemetry) ObserveCall(string, string, time.Duration) {}
func (nopTelemetry) AuthFailure(string)                        {}

// observeInterceptor измеряет итог вызова; стоит снаружи восстановления, поэтому видит INTERNAL после паники.
func observeInterceptor(tel Telemetry) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		tel.ObserveCall(info.FullMethod, status.Code(err).String(), time.Since(start))
		return resp, err
	}
}

// recoverInterceptor: паника обработчика → INTERNAL без текста и стека в ответе; стек — в журнал (FR-019).
// В журнал попадает тип значения паники, не его текст: текст может содержать данные.
func recoverInterceptor(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if r := recover(); r != nil {
				logger.ErrorContext(ctx, "паника обработчика",
					slog.String("method", info.FullMethod),
					slog.String("panic_type", fmt.Sprintf("%T", r)),
					slog.String("stack", string(debug.Stack())),
				)
				resp, err = nil, status.Error(codes.Internal, "internal error")
			}
		}()
		return handler(ctx, req)
	}
}

// deadlineInterceptor задаёт срок обработки ROUTER_REQUEST_TIMEOUT. WithTimeout оставляет меньший из сроков:
// если клиент прислал свой, более короткий, действует его.
func deadlineInterceptor(timeout time.Duration) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return handler(ctx, req)
	}
}

// countAuth считает отказы проверки вызывающего, не меняя её результата.
func countAuth(ic grpc.UnaryServerInterceptor, tel Telemetry) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		resp, err := ic(ctx, req, info, handler)
		switch status.Code(err) {
		case codes.Unauthenticated:
			tel.AuthFailure(reasonUnauthenticated)
		case codes.PermissionDenied:
			tel.AuthFailure(reasonPermissionDenied)
		}
		return resp, err
	}
}
