// Программа эмулятора роутеров (FR-020). Без аргументов — флот роутеров к router-manager; подкоманда sign печатает
// метаданные подписи для grpcurl. Параметры — только из окружения; значений по умолчанию нет.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/gluhov-d/iot-platform/services/router-manager/emulator"
	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

// roundRobin — балансировка по всем адресам dns:/// (R11): без неё pick_first шлёт всё в один экземпляр.
const roundRobin = `{"loadBalancingConfig":[{"round_robin":{}}]}`

const usage = `Использование:
  router-emulator                       запуск флота (параметры — EMULATOR_* и ROUTER_AUTH_*)
  router-emulator load
      нагрузочный прогон EMULATOR_LOAD_DURATION, в конце одна строка сводки (режим, p50/p95/p99 опроса, частота, доля из кэша,
      задержка выдачи deliver_* — от created_at команды до получения роутером); способ получения команд — EMULATOR_MODE=poll|watch;
      EMULATOR_LOAD_SCRAPE_URLS — адреса /metrics экземпляров router-manager через запятую (для доли из кэша).
  router-emulator sign <router-id> PollCommand
  router-emulator sign <router-id> WatchCommands
  router-emulator sign <router-id> ReportResult <command_id> <outcome> [message]
      печатает строки -H 'x-router-…: …' для grpcurl с новым nonce; ключ — ROUTER_AUTH_CURRENT_KEY_ID.
      метод — короткое имя или полное (/iotplatform.router.v1.RouterAgentService/PollCommand).
      outcome — SUCCESS, FAILED или полное имя COMMAND_OUTCOME_SUCCESS / COMMAND_OUTCOME_FAILED.
      тело запроса в grpcurl -d передаётся тем же значением, что подписано.
`

func main() {
	args := os.Args[1:]
	if len(args) > 0 && (args[0] == "-h" || args[0] == "--help" || args[0] == "help") {
		fmt.Print(usage)
		return
	}
	if len(args) == 1 && args[0] == "load" {
		logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
		if err := runLoad(logger, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, "router-emulator load:", err)
			os.Exit(1)
		}
		return
	}
	if len(args) > 0 && args[0] == "sign" {
		if err := runSign(args[1:], os.LookupEnv, os.Stdout, time.Now()); err != nil {
			fmt.Fprintln(os.Stderr, "router-emulator sign:", err)
			fmt.Fprint(os.Stderr, usage)
			os.Exit(2)
		}
		return
	}
	if len(args) > 0 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("эмулятор остановлен с ошибкой", "err", err.Error())
		os.Exit(1)
	}
}

// run — флот роутеров и HTTP /metrics до SIGTERM/SIGINT; по сигналу флот останавливается.
func run(logger *slog.Logger) error {
	set, rc, err := loadSettings(os.LookupEnv, time.Now().UnixNano())
	if err != nil {
		return err
	}
	kr, err := loadKeyring(os.LookupEnv)
	if err != nil {
		return err
	}

	// Стенд без TLS: внутренняя сеть compose. Для продуктивного контура — отдельное решение.
	conn, err := grpc.NewClient(rc.target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(roundRobin))
	if err != nil {
		return fmt.Errorf("клиент gRPC: %w", err)
	}
	defer func() { _ = conn.Close() }()

	m := emulator.NewMetrics()
	fleet, err := emulator.NewFleet(routerv1.NewRouterAgentServiceClient(conn), kr, set, m, logger)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(m.Registry(), promhttp.HandlerOpts{}))
	srv := &http.Server{Addr: ":" + rc.metricsPort, Handler: mux}
	srvErr := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			srvErr <- err
		}
	}()

	fleetDone := make(chan struct{})
	go func() {
		defer close(fleetDone)
		_ = fleet.Run(ctx)
	}()
	logger.Info("эмулятор запущен", "mode", set.Mode, "routers", set.Routers, "target", rc.target, "metrics_port", rc.metricsPort)

	var runErr error
	select {
	case <-ctx.Done():
	case err := <-srvErr:
		runErr = fmt.Errorf("метрики: %w", err)
		stop()
	}
	<-fleetDone
	_ = srv.Close()
	logger.Info("эмулятор остановлен")
	return runErr
}

// runSign печатает заголовки подписи для grpcurl. Аргументы: <router-id> <метод> [command_id outcome [message]].
func runSign(args []string, lookup lookupFunc, out io.Writer, now time.Time) error {
	if len(args) < 2 {
		return errors.New("нужны <router-id> и <метод>")
	}
	routerID, method := args[0], args[1]
	call := routerauth.Call{RouterID: routerID}
	switch method {
	case "PollCommand", routerv1.RouterAgentService_PollCommand_FullMethodName:
		if len(args) != 2 {
			return errors.New("PollCommand не принимает аргументов тела")
		}
		call.FullMethod = routerv1.RouterAgentService_PollCommand_FullMethodName
	case "WatchCommands", routerv1.RouterAgentService_WatchCommands_FullMethodName:
		// Открытие потока (ADR-0028): подписывается один раз, метод — WatchCommands, тело пустое.
		if len(args) != 2 {
			return errors.New("WatchCommands не принимает аргументов тела")
		}
		call.FullMethod = routerv1.RouterAgentService_WatchCommands_FullMethodName
	case "ReportResult", routerv1.RouterAgentService_ReportResult_FullMethodName:
		if len(args) < 4 || len(args) > 5 {
			return errors.New("ReportResult: нужны <command_id> <outcome> и необязательный [message]")
		}
		outcome, err := outcomeName(args[3])
		if err != nil {
			return err
		}
		call.FullMethod = routerv1.RouterAgentService_ReportResult_FullMethodName
		call.Body = routerauth.Body{CommandID: args[2], Outcome: outcome}
		if len(args) == 5 {
			call.Body.Message = args[4]
		}
	default:
		return fmt.Errorf("неизвестный метод %q: PollCommand, WatchCommands или ReportResult", method)
	}

	kr, err := loadKeyring(lookup)
	if err != nil {
		return err
	}
	md, err := emulator.SignMetadata(kr, call, now)
	if err != nil {
		return err
	}
	for _, key := range []string{routerauth.HeaderRouterID, routerauth.HeaderTS, routerauth.HeaderNonce,
		routerauth.HeaderKeyID, routerauth.HeaderSig} {
		fmt.Fprintf(out, "-H '%s: %s'\n", key, md.Get(key)[0])
	}
	return nil
}

// outcomeName приводит исход к имени значения enum: SUCCESS → COMMAND_OUTCOME_SUCCESS (как в строке подписи).
func outcomeName(s string) (string, error) {
	candidates := []string{s, "COMMAND_OUTCOME_" + s}
	for _, c := range candidates {
		if v, ok := routerv1.CommandOutcome_value[c]; ok && v != 0 {
			return c, nil
		}
	}
	return "", fmt.Errorf("неизвестный outcome %q: SUCCESS или FAILED", s)
}
