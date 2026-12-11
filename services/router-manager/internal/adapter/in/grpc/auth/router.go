package auth

import (
	"context"
	"log/slog"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

type routerIDKey struct{}

// RouterIDFromContext возвращает идентификатор роутера, чья подпись проверена перехватчиком.
func RouterIDFromContext(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(routerIDKey{}).(string)
	return id, ok && id != ""
}

// NewRouterInterceptor проверяет подпись запроса роутера для RouterAgentService: метаданные → подпись по телу
// (routerauth.Keyring) → одноразовость (ReplayGuard). Только верная подпись доходит до хранилищ одноразовости.
// Отказ — UNAUTHENTICATED без подробностей, причина — в журнал; router_id кладётся в контекст для обработчика.
func NewRouterInterceptor(kr routerauth.Keyring, guard *ReplayGuard, clock Clock, logger *slog.Logger) grpc.UnaryServerInterceptor {
	if logger == nil {
		logger = slog.Default()
	}
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if !strings.HasPrefix(info.FullMethod, RouterAgentPrefix) {
			return handler(ctx, req)
		}
		rid, err := verifyRouter(ctx, kr, guard, clock, logger, info.FullMethod, bodyOf(req))
		if err != nil {
			return nil, err
		}
		return handler(context.WithValue(ctx, routerIDKey{}, rid), req)
	}
}

// verifyRouter — проверка вызова роутера, общая для унарных и потоковых методов: метаданные → подпись по методу и
// телу → одноразовость. Возвращает router_id из проверенной подписи; отказ — готовый статус gRPC.
func verifyRouter(ctx context.Context, kr routerauth.Keyring, guard *ReplayGuard, clock Clock, logger *slog.Logger,
	fullMethod string, body routerauth.Body) (string, error) {
	meta, ok := routerMeta(ctx)
	if !ok {
		logger.WarnContext(ctx, "нет метаданных подписи роутера", "method", fullMethod)
		return "", status.Error(codes.Unauthenticated, "unauthenticated")
	}
	call := routerauth.Call{FullMethod: fullMethod, RouterID: meta.RouterID, Body: body}
	if err := kr.Verify(call, meta, clock.Now()); err != nil {
		logger.WarnContext(ctx, "подпись роутера отклонена", "method", fullMethod, "router_id", meta.RouterID, "reason", err.Error())
		return "", status.Error(codes.Unauthenticated, "unauthenticated")
	}
	if err := guard.Check(ctx, meta.RouterID, meta.Sig); err != nil {
		if status.Code(err) == codes.Unavailable {
			return "", err
		}
		logger.WarnContext(ctx, "повтор подписи роутера отклонён", "method", fullMethod, "router_id", meta.RouterID)
		return "", err
	}
	return meta.RouterID, nil
}

// bodyOf — поля тела, которые покрывает подпись (data-model.md). PollCommand тела не имеет: поля пустые.
func bodyOf(req any) routerauth.Body {
	if r, ok := req.(*routerv1.ReportResultRequest); ok {
		return routerauth.Body{
			CommandID: r.GetCommandId(),
			Outcome:   r.GetOutcome().String(),
			Message:   r.GetMessage(),
		}
	}
	return routerauth.Body{}
}

// routerMeta читает x-router-*; повторяющийся заголовок — отсутствие метаданных.
func routerMeta(ctx context.Context) (routerauth.Meta, bool) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return routerauth.Meta{}, false
	}
	get := func(key string) (string, bool) {
		vals := md.Get(key)
		if len(vals) != 1 {
			return "", false
		}
		return vals[0], true
	}
	var meta routerauth.Meta
	var fields = []struct {
		key string
		dst *string
	}{
		{routerauth.HeaderRouterID, &meta.RouterID},
		{routerauth.HeaderTS, &meta.TS},
		{routerauth.HeaderNonce, &meta.Nonce},
		{routerauth.HeaderKeyID, &meta.KeyID},
		{routerauth.HeaderSig, &meta.Sig},
	}
	for _, f := range fields {
		v, ok := get(f.key)
		if !ok {
			return routerauth.Meta{}, false
		}
		*f.dst = v
	}
	return meta, true
}
