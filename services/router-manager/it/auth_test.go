//go:build integration

package it

import (
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

// T033 (R15, R23; FR-017, FR-018, SC-005): методы администратора — сервисный токен с нужной ролью;
// методы роутера — только подписанные запросы, одноразовые. Тексты отказов — без подробностей.

// p6cExpectCode проверяет, что вызов отказал с кодом и текстом без подробностей.
func p6cExpectCode(t *testing.T, what string, err error, want codes.Code, msg string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: ожидался отказ %v, вызов прошёл", what, want)
	}
	st, _ := status.FromError(err)
	if st.Code() != want {
		t.Fatalf("%s: код %v, ожидался %v (%v)", what, st.Code(), want, err)
	}
	if st.Message() != msg {
		t.Errorf("%s: текст %q, ожидался %q", what, st.Message(), msg)
	}
}

// p6cAdminCtx — контекст вызова администратора с токеном (пустой токен — без заголовка).
func p6cAdminCtx(tok string) (context.Context, context.CancelFunc) {
	ctx := context.Background()
	if tok != "" {
		ctx = withToken(ctx, tok)
	}
	return context.WithTimeout(ctx, 5*time.Second)
}

const p6cUnknownCommand = "00000000-0000-7000-8000-000000000000"

func TestAdminWithoutToken(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	admin := dialAdmin(t, inst.Addr())

	ctx, cancel := p6cAdminCtx("")
	defer cancel()
	_, err := admin.CreateCommand(ctx, createReq(p6cRouterID("p6c33a")))
	p6cExpectCode(t, "CreateCommand без токена", err, codes.Unauthenticated, "unauthenticated")
	_, err = admin.GetCommand(ctx, &routerv1.GetCommandRequest{CommandId: p6cUnknownCommand})
	p6cExpectCode(t, "GetCommand без токена", err, codes.Unauthenticated, "unauthenticated")
}

func TestAdminForeignAudience(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	admin := dialAdmin(t, inst.Addr())
	// Токен другого сервиса: аудитория device-service, роли есть — отказ по аудитории.
	tok := clientToken(t, "device-service-consumer")

	ctx, cancel := p6cAdminCtx(tok)
	defer cancel()
	_, err := admin.CreateCommand(ctx, createReq(p6cRouterID("p6c33b")))
	p6cExpectCode(t, "CreateCommand с токеном device-service-consumer", err, codes.Unauthenticated, "unauthenticated")
}

func TestReaderCannotCreate(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	admin := dialAdmin(t, inst.Addr())
	tok := clientToken(t, "router-manager-reader")

	ctx, cancel := p6cAdminCtx(tok)
	defer cancel()
	_, err := admin.CreateCommand(ctx, createReq(p6cRouterID("p6c33c")))
	p6cExpectCode(t, "CreateCommand читателем", err, codes.PermissionDenied, "permission denied")

	// Чтение разрешено роли commands.read: команды нет — NOT_FOUND, а не отказ доступа.
	_, err = admin.GetCommand(ctx, &routerv1.GetCommandRequest{CommandId: p6cUnknownCommand})
	if st, _ := status.FromError(err); st.Code() != codes.NotFound {
		t.Errorf("GetCommand читателем: код %v, ожидался NOT_FOUND", st.Code())
	}
}

func TestUserTokenDenied(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	admin := dialAdmin(t, inst.Addr())
	tok := userToken(t)

	ctx, cancel := p6cAdminCtx(tok)
	defer cancel()
	_, err := admin.CreateCommand(ctx, createReq(p6cRouterID("p6c33d")))
	p6cExpectCode(t, "CreateCommand пользовательским токеном", err, codes.PermissionDenied, "permission denied")
	_, err = admin.GetCommand(ctx, &routerv1.GetCommandRequest{CommandId: p6cUnknownCommand})
	p6cExpectCode(t, "GetCommand пользовательским токеном", err, codes.PermissionDenied, "permission denied")
}

func TestConsumerCreatesAndReads(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	admin := dialAdmin(t, inst.Addr())
	tok := clientToken(t, "router-manager-consumer")

	created := p6cCreate(t, admin, tok, p6cRouterID("p6c33e"))
	if !created.GetCreated() {
		t.Fatalf("created = false для новой команды")
	}
	ctx, cancel := p6cAdminCtx(tok)
	defer cancel()
	got, err := admin.GetCommand(ctx, &routerv1.GetCommandRequest{CommandId: created.GetCommand().GetCommandId()})
	if err != nil {
		t.Fatalf("GetCommand: %v", err)
	}
	if got.GetCommand().GetStatus() != routerv1.CommandStatus_COMMAND_STATUS_NEW {
		t.Errorf("статус = %v, ожидался NEW", got.GetCommand().GetStatus())
	}
}

func TestRouterWrongKeyRejected(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	cli := p6cDialAgent(t, inst.Addr())
	router := p6cRouterID("p6c33f")

	// Подпись другим мастер-ключом с тем же идентификатором ключа: проверка MAC не проходит.
	other, err := routerauth.NewKeyring(map[string][]byte{stk.keyID: []byte(randToken(16))}, stk.keyID, 60*time.Second)
	if err != nil {
		t.Fatalf("ключ: %v", err)
	}
	_, err = p6cPollMD(cli, p6cSign(t, other, p6cPollMethod, router, routerauth.Body{}))
	p6cExpectCode(t, "опрос с чужим мастер-ключом", err, codes.Unauthenticated, "unauthenticated")

	// Контроль: тот же роутер с верным ключом принимается.
	if _, err := p6cPoll(t, cli, stk.keyring(), router); err != nil {
		t.Errorf("опрос с верным ключом отклонён: %v", err)
	}
}

func TestUnsignedRouterRequest(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	cli := p6cDialAgent(t, inst.Addr())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := cli.PollCommand(ctx, &routerv1.PollCommandRequest{})
	p6cExpectCode(t, "опрос без метаданных подписи", err, codes.Unauthenticated, "unauthenticated")

	// Подпись есть, но частичная (нет x-router-sig): тоже отказ.
	md := p6cSign(t, stk.keyring(), p6cPollMethod, p6cRouterID("p6c33g"), routerauth.Body{})
	md.Delete("x-router-sig")
	pctx, pcancel := p6cCtx(md)
	defer pcancel()
	_, err = cli.PollCommand(pctx, &routerv1.PollCommandRequest{})
	p6cExpectCode(t, "опрос с неполной подписью", err, codes.Unauthenticated, "unauthenticated")
}

func TestReplayedRequestRejected(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	cli := p6cDialAgent(t, inst.Addr())
	router := p6cRouterID("p6c33h")

	md := p6cSign(t, stk.keyring(), p6cPollMethod, router, routerauth.Body{})
	if _, err := p6cPollMD(cli, md); err != nil {
		t.Fatalf("первый вызов с подписью: %v", err)
	}
	_, err := p6cPollMD(cli, md)
	p6cExpectCode(t, "повтор того же запроса", err, codes.Unauthenticated, "unauthenticated")
}

// TestReplayWithNonCanonicalSigRejected — повтор принятого запроса с той же подписью, записанной иначе (два неиспользуемых
// бита последнего символа base64url), не проходит как «новая» подпись: ключ одноразовости строился бы из другой строки (FR-018).
func TestReplayWithNonCanonicalSigRejected(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	cli := p6cDialAgent(t, inst.Addr())
	router := p6cRouterID("p6c33n")

	md := p6cSign(t, stk.keyring(), p6cPollMethod, router, routerauth.Body{})
	if _, err := p6cPollMD(cli, md); err != nil {
		t.Fatalf("первый вызов с подписью: %v", err)
	}
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	sig := md.Get("x-router-sig")[0]
	last := strings.IndexByte(alphabet, sig[len(sig)-1])
	if last < 0 {
		t.Fatalf("символ подписи %q вне алфавита base64url", sig[len(sig)-1])
	}
	for low := 0; low < 4; low++ {
		v := last&^3 | low
		if v == last {
			continue
		}
		variant := md.Copy()
		variant.Set("x-router-sig", sig[:len(sig)-1]+string(alphabet[v]))
		_, err := p6cPollMD(cli, variant)
		p6cExpectCode(t, "повтор с неканоничной записью подписи", err, codes.Unauthenticated, "unauthenticated")
	}
}

func TestTamperedReportRejected(t *testing.T) {
	inst := startInstance(t, instanceOpts{})
	admin := dialAdmin(t, inst.Addr())
	cli := p6cDialAgent(t, inst.Addr())
	kr := stk.keyring()
	tok := clientToken(t, "router-manager-consumer")
	router := p6cRouterID("p6c33i")

	created := p6cCreate(t, admin, tok, router)
	id := created.GetCommand().GetCommandId()
	if resp, err := p6cPoll(t, cli, kr, router); err != nil || resp.GetCommand().GetCommandId() != id {
		t.Fatalf("команда не выдана роутеру: %v", err)
	}

	// Подпись сделана для SUCCESS, в запросе — FAILED: тело не совпадает с подписью.
	md := p6cSign(t, kr, p6cReportMethod, router, routerauth.Body{CommandID: id,
		Outcome: routerv1.CommandOutcome_COMMAND_OUTCOME_SUCCESS.String(), Message: "тест: подмена"})
	ctx, cancel := p6cCtx(md)
	defer cancel()
	_, err := cli.ReportResult(ctx, &routerv1.ReportResultRequest{CommandId: id,
		Outcome: routerv1.CommandOutcome_COMMAND_OUTCOME_FAILED, Message: "тест: подмена"})
	p6cExpectCode(t, "ответ с подменённым итогом", err, codes.Unauthenticated, "unauthenticated")

	actx, acancel := p6cAdminCtx(tok)
	defer acancel()
	got, err := admin.GetCommand(actx, &routerv1.GetCommandRequest{CommandId: id})
	if err != nil {
		t.Fatalf("GetCommand: %v", err)
	}
	if st := got.GetCommand().GetStatus(); st != routerv1.CommandStatus_COMMAND_STATUS_SENT {
		t.Errorf("статус после подменённого ответа = %v, ожидался SENT (не изменился)", st)
	}
}

func TestReplayRejectedWithRedisPaused(t *testing.T) {
	first := startInstance(t, instanceOpts{})
	second := startInstance(t, instanceOpts{})
	kr := stk.keyring()
	cli1 := p6cDialAgent(t, first.Addr())
	cli2 := p6cDialAgent(t, second.Addr())
	router := p6cRouterID("p6c33j")

	redisPause(t)
	// Принятый запрос: Redis недоступен, подпись записана в PostgreSQL (router_auth_replay).
	md := p6cSign(t, kr, p6cPollMethod, router, routerauth.Body{})
	if _, err := p6cPollMD(cli1, md); err != nil {
		t.Fatalf("принятый опрос на паузе Redis: %v", err)
	}
	if n := dbCount(t, "SELECT count(*) FROM router_auth_replay WHERE router_id = $1", router); n < 1 {
		t.Fatalf("подпись не записана в router_auth_replay")
	}

	// Повтор на том же экземпляре и на втором: отказ через PostgreSQL.
	_, err := p6cPollMD(cli1, md)
	p6cExpectCode(t, "повтор на том же экземпляре на паузе Redis", err, codes.Unauthenticated, "unauthenticated")
	_, err = p6cPollMD(cli2, md)
	p6cExpectCode(t, "повтор на втором экземпляре на паузе Redis", err, codes.Unauthenticated, "unauthenticated")

	redisUnpause(t)
	// После снятия паузы повтор той же подписи — тоже отказ (Redis или PostgreSQL).
	_, err = p6cPollMD(cli2, md)
	p6cExpectCode(t, "повтор после снятия паузы", err, codes.Unauthenticated, "unauthenticated")
}
