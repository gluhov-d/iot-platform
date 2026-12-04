package emulator

import (
	"context"
	"log/slog"
	"math/rand"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

// Полные имена методов — как в строке подписи (data-model.md).
const (
	pollFullMethod   = "/iotplatform.router.v1.RouterAgentService/PollCommand"
	reportFullMethod = "/iotplatform.router.v1.RouterAgentService/ReportResult"
)

// Тексты ответов роутера; уходят администратору в поле message.
const (
	msgSuccess = "эмулятор: команда выполнена"
	msgFailed  = "эмулятор: отказ выполнения"
)

// decision — решение роутера по команде.
type decision int

const (
	decSuccess decision = iota
	decFailed
	decSilent
)

// router — один роутер флота: цикл опроса, исполнение, ответ. Поток случайных чисел — свой.
type router struct {
	id     string
	client routerv1.RouterAgentServiceClient
	kr     routerauth.Keyring
	set    Settings
	rnd    *rand.Rand
	m      *Metrics
	log    *slog.Logger
	now    func() time.Time
}

// run — цикл роутера до отмены ctx. Команда пришла с more_pending — следующий опрос сразу; иначе пауза PollInterval.
func (r *router) run(ctx context.Context, startDelay time.Duration) {
	if !sleep(ctx, startDelay) {
		return
	}
	for ctx.Err() == nil {
		more := r.pollOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		if more {
			continue
		}
		if !sleep(ctx, r.set.PollInterval) {
			return
		}
	}
}

// pollOnce делает один опрос и при команде её обрабатывает. Возвращает more_pending (false при ошибке).
func (r *router) pollOnce(ctx context.Context) bool {
	began := time.Now()
	callCtx, err := r.signed(ctx, pollFullMethod, routerauth.Body{})
	if err != nil {
		r.m.polls.WithLabelValues("error").Inc()
		r.log.Error("подпись опроса не сформирована", "err", err.Error())
		return false
	}
	callCtx, cancel := context.WithTimeout(callCtx, r.set.CallTimeout)
	resp, err := r.client.PollCommand(callCtx, &routerv1.PollCommandRequest{})
	cancel()
	r.m.pollDuration.Observe(time.Since(began).Seconds())
	if ctx.Err() != nil {
		return false
	}
	if err != nil {
		r.m.polls.WithLabelValues("error").Inc()
		r.log.Warn("опрос не удался", "code", status.Code(err).String())
		return false
	}
	cmd := resp.GetCommand()
	if cmd == nil {
		r.m.polls.WithLabelValues("empty").Inc()
		return resp.GetMorePending()
	}
	r.m.polls.WithLabelValues("command").Inc()
	r.m.commands.Inc()
	r.execute(ctx, cmd)
	return resp.GetMorePending()
}

// execute решает исход команды: молчание — без задержки и без ответа; иначе — задержка исполнения и ReportResult.
func (r *router) execute(ctx context.Context, cmd *routerv1.RouterCommand) {
	d := r.decide()
	if d == decSilent {
		r.m.silent.Inc()
		r.log.Debug("команда получена, ответ не отправляется", "command_id", cmd.GetCommandId())
		return
	}
	if !sleep(ctx, r.set.ExecDelay) {
		return
	}
	outcome, msg, label := routerv1.CommandOutcome_COMMAND_OUTCOME_SUCCESS, msgSuccess, "success"
	if d == decFailed {
		outcome, msg, label = routerv1.CommandOutcome_COMMAND_OUTCOME_FAILED, msgFailed, "failed"
	}
	callCtx, err := r.signed(ctx, reportFullMethod, routerauth.Body{
		CommandID: cmd.GetCommandId(),
		Outcome:   outcome.String(),
		Message:   msg,
	})
	if err != nil {
		r.m.reports.WithLabelValues("error").Inc()
		r.log.Error("подпись ответа не сформирована", "command_id", cmd.GetCommandId(), "err", err.Error())
		return
	}
	callCtx, cancel := context.WithTimeout(callCtx, r.set.CallTimeout)
	_, err = r.client.ReportResult(callCtx, &routerv1.ReportResultRequest{
		CommandId: cmd.GetCommandId(),
		Outcome:   outcome,
		Message:   msg,
	})
	cancel()
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		r.m.reports.WithLabelValues("error").Inc()
		r.log.Warn("ответ не принят", "command_id", cmd.GetCommandId(), "code", status.Code(err).String())
		return
	}
	r.m.reports.WithLabelValues(label).Inc()
}

// decide — одна случайная точка на команду: [0, S) — молчание, [S, S+F) — отказ, иначе успех.
// Так доля молчания и доля отказов совпадают с SilentRate и FailureRate по всем командам.
func (r *router) decide() decision {
	x := r.rnd.Float64()
	switch {
	case x < r.set.SilentRate:
		return decSilent
	case x < r.set.SilentRate+r.set.FailureRate:
		return decFailed
	default:
		return decSuccess
	}
}

// signed возвращает контекст вызова с заголовками подписи роутера (R17).
func (r *router) signed(ctx context.Context, method string, body routerauth.Body) (context.Context, error) {
	md, err := SignMetadata(r.kr, routerauth.Call{FullMethod: method, RouterID: r.id, Body: body}, r.now())
	if err != nil {
		return nil, err
	}
	return metadata.NewOutgoingContext(ctx, md), nil
}

// sleep ждёт d или отмену ctx; false — ctx отменён.
func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
