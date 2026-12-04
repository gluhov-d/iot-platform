package auth

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"google.golang.org/grpc"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

// NewRouterStreamInterceptor — проверка подписи роутера при открытии потока RouterAgentService (WatchCommands,
// ADR-0028): те же метаданные, подпись по методу и пустому телу и одноразовость, что у унарных вызовов. Подписывается
// только открытие; сообщения потока подписи не несут, а срок жизни потока ограничивает сервер
// (ROUTER_WATCH_MAX_DURATION): следующее подключение подписывается заново. Проверка (в том числе обращения к
// хранилищам одноразовости) ограничена verifyTimeout (ROUTER_REQUEST_TIMEOUT, как у унарных вызовов); сам поток этим
// сроком не ограничен. Чужие методы пропускаются без изменений.
func NewRouterStreamInterceptor(kr routerauth.Keyring, guard *ReplayGuard, clock Clock, logger *slog.Logger,
	verifyTimeout time.Duration) grpc.StreamServerInterceptor {
	if logger == nil {
		logger = slog.Default()
	}
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if !strings.HasPrefix(info.FullMethod, RouterAgentPrefix) {
			return handler(srv, ss)
		}
		vctx, cancel := context.WithTimeout(ss.Context(), verifyTimeout)
		rid, err := verifyRouter(vctx, kr, guard, clock, logger, info.FullMethod, routerauth.Body{})
		cancel()
		if err != nil {
			return err
		}
		return handler(srv, &routerStream{ServerStream: ss, ctx: context.WithValue(ss.Context(), routerIDKey{}, rid)})
	}
}

// routerStream отдаёт обработчику контекст с router_id из проверенной подписи.
type routerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *routerStream) Context() context.Context { return s.ctx }
