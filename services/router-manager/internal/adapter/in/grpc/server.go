// Package grpc — входящий gRPC-адаптер router-manager: RouterAdminService (администратор, сервисный токен),
// RouterAgentService (роутеры, подпись HMAC), служебные health и reflection.
package grpc

import (
	"context"
	"log/slog"
	"net"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"

	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
)

// Имена сервисов контракта — для статуса здоровья.
const (
	adminServiceName = "iotplatform.router.v1.RouterAdminService"
	agentServiceName = "iotplatform.router.v1.RouterAgentService"
)

// keepaliveMinTime — минимальный интервал PING, который сервер принимает; значение по умолчанию библиотеки gRPC.
// Это протокольная защита, не настройка стенда, поэтому в конфигурацию не выносится.
const keepaliveMinTime = 5 * time.Minute

// Options — зависимости и параметры сервера; значения приходят из internal/config.
type Options struct {
	Admin Admin
	Agent Agent
	// Auth — проверки вызывающего по порядку: сервисный токен (RouterAdminService), подпись роутера (RouterAgentService).
	// Каждая пропускает чужие методы без изменений.
	Auth []grpc.UnaryServerInterceptor
	// AuthStream — проверки вызывающего для потоковых методов (подпись роутера при открытии WatchCommands).
	AuthStream []grpc.StreamServerInterceptor
	// Watch — потоковая выдача (ADR-0028); nil — WatchCommands отвечает UNIMPLEMENTED.
	Watch Watcher
	// WatchTelemetry — число открытых потоков; nil допустим.
	WatchTelemetry       WatchTelemetry
	WatchMaxStreams      int           // ROUTER_WATCH_MAX_STREAMS
	WatchMaxDuration     time.Duration // ROUTER_WATCH_MAX_DURATION
	WatchSendTimeout     time.Duration // ROUTER_WATCH_SEND_TIMEOUT
	KeepaliveTime        time.Duration // ROUTER_GRPC_KEEPALIVE_TIME
	KeepaliveTimeout     time.Duration // ROUTER_GRPC_KEEPALIVE_TIMEOUT
	Telemetry            Telemetry
	RequestTimeout       time.Duration
	MaxConcurrentStreams uint32
	Reflection           bool
	Logger               *slog.Logger
}

// Server — gRPC-сервер с перехватчиками по порядку plan.md: наблюдение → восстановление после паники →
// срок → проверка вызывающего → обработчик.
type Server struct {
	srv    *grpc.Server
	health *health.Server
	logger *slog.Logger
	// stopStreams — начало остановки: потоки WatchCommands завершаются статусом OK, не дожидаясь срока жизни.
	stopStreams context.CancelFunc
}

// NewServer собирает сервер; Serve запускает его.
func NewServer(o Options) *Server {
	logger := o.Logger
	if logger == nil {
		logger = slog.Default()
	}
	tel := o.Telemetry
	if tel == nil {
		tel = nopTelemetry{}
	}

	chain := []grpc.UnaryServerInterceptor{
		observeInterceptor(tel),
		recoverInterceptor(logger),
		deadlineInterceptor(o.RequestTimeout),
	}
	for _, ic := range o.Auth {
		chain = append(chain, countAuth(ic, tel))
	}

	streamChain := []grpc.StreamServerInterceptor{
		observeStreamInterceptor(tel),
		recoverStreamInterceptor(logger),
	}
	for _, ic := range o.AuthStream {
		streamChain = append(streamChain, countAuthStream(ic, tel))
	}

	// Проверка живости клиента: соединение, которое умерло без FIN (питание, сеть), закрывается сервером, а не держит
	// поток и место под него до таймаута TCP. Значения не заданы — проверка выключена (тесты без потоков).
	kp := keepalive.ServerParameters{}
	if o.KeepaliveTime > 0 {
		kp = keepalive.ServerParameters{Time: o.KeepaliveTime, Timeout: o.KeepaliveTimeout}
	}
	srv := grpc.NewServer(
		grpc.KeepaliveParams(kp),
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.ChainUnaryInterceptor(chain...),
		grpc.ChainStreamInterceptor(streamChain...),
		grpc.MaxConcurrentStreams(o.MaxConcurrentStreams),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: keepaliveMinTime}),
	)

	hs := health.NewServer()
	grpc_health_v1.RegisterHealthServer(srv, hs)
	routerv1.RegisterRouterAdminServiceServer(srv, &adminHandler{svc: o.Admin, logger: logger})
	streamsCtx, stopStreams := context.WithCancel(context.Background())
	wtel := o.WatchTelemetry
	if wtel == nil {
		wtel = nopWatchTelemetry{}
	}
	routerv1.RegisterRouterAgentServiceServer(srv, &agentHandler{
		svc: o.Agent, logger: logger,
		watch: o.Watch, wtel: wtel, maxStreams: int64(o.WatchMaxStreams), maxDuration: o.WatchMaxDuration, sendTimeout: o.WatchSendTimeout,
		stopping: streamsCtx,
	})
	if o.Reflection {
		reflection.Register(srv)
	}
	return &Server{srv: srv, health: hs, logger: logger, stopStreams: stopStreams}
}

// Serve принимает соединения на lis; здоровье — SERVING перед приёмом.
func (s *Server) Serve(lis net.Listener) error {
	for _, svc := range []string{"", adminServiceName, agentServiceName} {
		s.health.SetServingStatus(svc, grpc_health_v1.HealthCheckResponse_SERVING)
	}
	return s.srv.Serve(lis)
}

// Shutdown переводит здоровье в NOT_SERVING и останавливает сервер: текущие вызовы дожидаются не дольше timeout
// (ROUTER_SHUTDOWN_TIMEOUT), затем обрываются.
func (s *Server) Shutdown(timeout time.Duration) {
	s.health.Shutdown()
	s.stopStreams()
	done := make(chan struct{})
	go func() {
		s.srv.GracefulStop()
		close(done)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		s.logger.Warn("остановка по сроку: оставшиеся вызовы обрываются")
		s.srv.Stop()
		<-done
	}
}
