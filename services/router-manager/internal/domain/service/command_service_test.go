package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/port"
)

var t0 = time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

const (
	routerA   = "r-1"
	routerB   = "r-2"
	requestID = "req-1"
)

var defaultOpts = Options{NegCacheEnabled: true, NegCacheTTL: 15 * time.Second, GenTTL: time.Hour}

type fixture struct {
	svc     *CommandService
	store   *fakeStore
	cache   *fakeCache
	metrics *fakeMetrics
	clock   *fakeClock
	log     *[]string
}

func newFixture(opts Options) *fixture {
	log := &[]string{}
	clock := &fakeClock{now: t0.Add(time.Minute)}
	f := &fixture{
		store:   newFakeStore(clock, log),
		cache:   newFakeCache(log),
		metrics: newFakeMetrics(),
		clock:   clock,
		log:     log,
	}
	f.svc = NewCommandService(f.store, f.cache, f.metrics, clock, &fakeIDs{}, slog.New(slog.DiscardHandler), opts)
	return f
}

func rebootInput(router, req string) model.NewCommand {
	return model.NewCommand{RouterID: router, Type: model.TypeReboot, RequestID: req, CreatedBy: "router-manager-consumer"}
}

func mustCreate(t *testing.T, f *fixture, router, req string) model.Command {
	t.Helper()
	cmd, created, err := f.svc.Create(context.Background(), rebootInput(router, req))
	if err != nil || !created {
		t.Fatalf("Create = created %v, err %v", created, err)
	}
	return cmd
}

func isNotCreated(err error) bool { return errors.Is(err, model.ErrCommandNotCreated) }

// --- Poll ---

func TestPollEmptyCacheHitSkipsStore(t *testing.T) {
	f := newFixture(defaultOpts)
	f.cache.empty[routerA] = true

	res, err := f.svc.Poll(context.Background(), routerA)
	if err != nil {
		t.Fatalf("Poll: %v", err)
	}
	if res.Command != nil || res.MorePending {
		t.Fatalf("ответ = %+v, want пусто", res)
	}
	if !reflect.DeepEqual(*f.log, []string{"cache.has"}) {
		t.Fatalf("вызовы = %v, want только cache.has (без хранилища)", *f.log)
	}
	if f.metrics.polls["cache/empty"] != 1 {
		t.Fatalf("polls = %v, want cache/empty=1", f.metrics.polls)
	}
}

func TestPollMissReadsGenerationBeforeStore(t *testing.T) {
	f := newFixture(defaultOpts)

	if _, err := f.svc.Poll(context.Background(), routerA); err != nil {
		t.Fatalf("Poll: %v", err)
	}
	want := []string{"cache.has", "cache.gen", "store.issue", "cache.mark"}
	if !reflect.DeepEqual(*f.log, want) {
		t.Fatalf("порядок вызовов = %v, want %v", *f.log, want)
	}
}

func TestPollEmptyResponseMarksNegCacheWithTTL(t *testing.T) {
	f := newFixture(defaultOpts)

	res, err := f.svc.Poll(context.Background(), routerA)
	if err != nil || res.Command != nil {
		t.Fatalf("Poll = %+v, %v; want пусто без ошибки", res, err)
	}
	if !f.cache.empty[routerA] {
		t.Fatalf("запись «нет команды» не записана")
	}
	if f.cache.markTTL != defaultOpts.NegCacheTTL {
		t.Fatalf("срок записи = %v, want %v", f.cache.markTTL, defaultOpts.NegCacheTTL)
	}
	if f.metrics.polls["db/empty"] != 1 {
		t.Fatalf("polls = %v, want db/empty=1", f.metrics.polls)
	}
}

// Гонка: команда создана между чтением базы и записью кэша. Запись «нет команды» не должна остаться.
func TestPollRaceCreateBetweenReadAndMarkLeavesNoEmptyRecord(t *testing.T) {
	f := newFixture(defaultOpts)
	f.store.afterEmptyIssue = func() {
		mustCreate(t, f, routerA, requestID) // создание: фиксация, затем смена поколения
	}

	res, err := f.svc.Poll(context.Background(), routerA)
	if err != nil || res.Command != nil {
		t.Fatalf("первый опрос = %+v, %v; want пусто (чтение базы до создания)", res, err)
	}
	if f.cache.empty[routerA] {
		t.Fatalf("запись «нет команды» осталась после гонки создания")
	}

	res, err = f.svc.Poll(context.Background(), routerA)
	if err != nil || res.Command == nil {
		t.Fatalf("второй опрос = %+v, %v; want команда", res, err)
	}
	if res.Command.Status != model.StatusSent {
		t.Fatalf("статус выданной команды = %s, want SENT", res.Command.Status)
	}
}

func TestPollIssuesCommandAndReportsMorePending(t *testing.T) {
	f := newFixture(defaultOpts)
	first := mustCreate(t, f, routerA, "req-1")
	mustCreate(t, f, routerA, "req-2")
	mustCreate(t, f, routerA, "req-3")

	res, err := f.svc.Poll(context.Background(), routerA)
	if err != nil {
		t.Fatalf("Poll: %v", err)
	}
	if res.Command == nil || res.Command.ID != first.ID {
		t.Fatalf("выдана %+v, want самую старую %s", res.Command, first.ID)
	}
	if !res.MorePending {
		t.Fatalf("MorePending = false, want true (остались NEW)")
	}
	if res.Command.Status != model.StatusSent || res.Command.SentAt.IsZero() {
		t.Fatalf("после выдачи статус %s, sent_at %v", res.Command.Status, res.Command.SentAt)
	}
	if f.metrics.polls["db/command"] != 1 {
		t.Fatalf("polls = %v, want db/command=1", f.metrics.polls)
	}
	if len(f.metrics.dispatch) != 1 || f.metrics.dispatch[0] <= 0 {
		t.Fatalf("dispatch = %v, want одно наблюдение > 0", f.metrics.dispatch)
	}
}

func TestPollLastCommandHasNoMorePending(t *testing.T) {
	f := newFixture(defaultOpts)
	mustCreate(t, f, routerA, requestID)

	res, err := f.svc.Poll(context.Background(), routerA)
	if err != nil || res.Command == nil || res.MorePending {
		t.Fatalf("Poll = %+v, %v; want команда без more_pending", res, err)
	}
}

func TestPollCacheDisabledMakesNoCacheCalls(t *testing.T) {
	opts := defaultOpts
	opts.NegCacheEnabled = false
	f := newFixture(opts)
	f.cache.empty[routerA] = true // даже если запись есть — кэш не читается

	if _, err := f.svc.Poll(context.Background(), routerA); err != nil {
		t.Fatalf("Poll: %v", err)
	}
	if _, _, err := f.svc.Create(context.Background(), rebootInput(routerA, requestID)); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if f.cache.calls != 0 {
		t.Fatalf("обращений к кэшу = %d, want 0 при ROUTER_NEG_CACHE_ENABLED=false", f.cache.calls)
	}
	if want := []string{"store.issue", "store.create"}; !reflect.DeepEqual(*f.log, want) {
		t.Fatalf("вызовы = %v, want %v", *f.log, want)
	}
}

func TestPollCacheErrorsFallBackToStore(t *testing.T) {
	tests := []struct {
		name      string
		failOp    string
		createCmd bool   // есть ли команда: при пустом ответе запись «нет команды» пробуется
		wantOp    string // ключ метрики ошибки кэша
		wantMark  bool   // должна ли быть попытка записи «нет команды»
	}{
		{"ошибка чтения записи «нет команды»", "has", true, port.CacheOpGet, false},
		{"ошибка чтения поколения", "gen", true, port.CacheOpGeneration, false},
		{"ошибка записи «нет команды» при пустом ответе", "mark", false, port.CacheOpSet, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(defaultOpts)
			f.cache.failOn[tt.failOp] = errors.New("redis: timeout")
			if tt.createCmd {
				mustCreate(t, f, routerA, requestID)
			}

			res, err := f.svc.Poll(context.Background(), routerA)
			if err != nil {
				t.Fatalf("Poll вернул ошибку %v; ошибка кэша должна проходить через хранилище", err)
			}
			if tt.createCmd && res.Command == nil {
				t.Fatalf("команда не выдана при сбое кэша")
			}
			if f.metrics.cacheErrs[tt.wantOp] != 1 {
				t.Fatalf("cache errors = %v, want %s=1", f.metrics.cacheErrs, tt.wantOp)
			}
			if marked := countCalls(*f.log, "cache.mark") > 0; marked != tt.wantMark {
				t.Fatalf("попытка записи = %v, want %v", marked, tt.wantMark)
			}
		})
	}
}

func TestPollStoreErrorIsUnavailable(t *testing.T) {
	f := newFixture(defaultOpts)
	f.store.issueErr = errors.New("connection refused")

	_, err := f.svc.Poll(context.Background(), routerA)
	if !errors.Is(err, model.ErrStorageUnavailable) {
		t.Fatalf("Poll = %v, want ErrStorageUnavailable", err)
	}
}

func TestPollDeadlinePassesThrough(t *testing.T) {
	f := newFixture(defaultOpts)
	f.store.issueErr = context.DeadlineExceeded

	_, err := f.svc.Poll(context.Background(), routerA)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Poll = %v, want срок контекста без подмены (адаптер переведёт в DEADLINE_EXCEEDED)", err)
	}
}

// --- Create ---

func TestCreateStoresBeforeBumpingGeneration(t *testing.T) {
	f := newFixture(defaultOpts)

	cmd, created, err := f.svc.Create(context.Background(), rebootInput(routerA, requestID))
	if err != nil || !created {
		t.Fatalf("Create = created %v, err %v", created, err)
	}
	if cmd.Status != model.StatusNew || cmd.ID == "" {
		t.Fatalf("команда = %+v, want NEW с идентификатором", cmd)
	}
	want := []string{"store.create", "cache.bump"}
	if !reflect.DeepEqual(*f.log, want) {
		t.Fatalf("порядок = %v, want %v (сначала хранилище, затем поколение)", *f.log, want)
	}
	if f.cache.gens[routerA] != 1 {
		t.Fatalf("поколение = %d, want 1", f.cache.gens[routerA])
	}
	if f.cache.bumpTTL != defaultOpts.GenTTL {
		t.Fatalf("срок поколения = %v, want %v", f.cache.bumpTTL, defaultOpts.GenTTL)
	}
	if !reflect.DeepEqual(f.metrics.created, []model.CommandType{model.TypeReboot}) {
		t.Fatalf("created = %v", f.metrics.created)
	}
}

func TestCreateRepeatReturnsStoredStatusAndCreatedFalse(t *testing.T) {
	f := newFixture(defaultOpts)
	first := mustCreate(t, f, routerA, requestID)
	f.store.cmds[first.ID].Status = model.StatusSuccess // команда уже выполнилась

	cmd, created, err := f.svc.Create(context.Background(), rebootInput(routerA, requestID))
	if err != nil {
		t.Fatalf("повтор: %v", err)
	}
	if created {
		t.Fatalf("created = true на повторе, want false")
	}
	if cmd.ID != first.ID || cmd.Status != model.StatusSuccess {
		t.Fatalf("повтор = %s %s, want %s SUCCESS", cmd.ID, cmd.Status, first.ID)
	}
	if len(f.metrics.created) != 1 {
		t.Fatalf("created счётчик = %d, want 1 (повтор не создаёт)", len(f.metrics.created))
	}
	if len(f.store.order) != 1 {
		t.Fatalf("строк в хранилище = %d, want 1", len(f.store.order))
	}
}

func TestCreateErrorClassification(t *testing.T) {
	tests := []struct {
		name    string
		err     error
		wantErr error
	}{
		{"запись точно не выполнена", fmt.Errorf("insert: %w", port.ErrNotApplied), model.ErrCommandNotCreated},
		{"обрыв после отправки", errors.New("connection reset by peer"), model.ErrResultUnknown},
		{"срок истёк", context.DeadlineExceeded, model.ErrResultUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(defaultOpts)
			f.store.createErr = tt.err

			_, _, err := f.svc.Create(context.Background(), rebootInput(routerA, requestID))
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Create = %v, want %v", err, tt.wantErr)
			}
			if isNotCreated(err) != (tt.wantErr == model.ErrCommandNotCreated) {
				t.Fatalf("ошибка COMMAND_NOT_CREATED: %v", err)
			}
			for _, c := range *f.log {
				if c == "cache.bump" {
					t.Fatalf("поколение сброшено при неуспешной записи")
				}
			}
			if len(f.metrics.created) != 0 {
				t.Fatalf("created счётчик = %d при ошибке", len(f.metrics.created))
			}
		})
	}
}

func TestCreateValidationBeforeStore(t *testing.T) {
	tests := []struct {
		name  string
		in    model.NewCommand
		field string
	}{
		{"плохой router_id", model.NewCommand{RouterID: "bad router", Type: model.TypeReboot, RequestID: requestID}, "router_id"},
		{"пустой request_id", model.NewCommand{RouterID: routerA, Type: model.TypeReboot}, "request_id"},
		{"тип не указан", model.NewCommand{RouterID: routerA, RequestID: requestID}, "type"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(defaultOpts)
			_, _, err := f.svc.Create(context.Background(), tt.in)
			var fe *model.InvalidFieldError
			if !errors.As(err, &fe) || fe.Field != tt.field {
				t.Fatalf("Create = %v, want поле %s", err, tt.field)
			}
			if len(*f.log) != 0 {
				t.Fatalf("хранилище и кэш вызваны при неверном вводе: %v", *f.log)
			}
		})
	}
}

func TestCreateBumpErrorIsCountedNotReturned(t *testing.T) {
	f := newFixture(defaultOpts)
	f.cache.failOn["bump"] = errors.New("redis: timeout")

	cmd, created, err := f.svc.Create(context.Background(), rebootInput(routerA, requestID))
	if err != nil || !created || cmd.ID == "" {
		t.Fatalf("Create = %+v, created %v, err %v; ошибка кэша не должна менять ответ", cmd, created, err)
	}
	if f.metrics.cacheErrs[port.CacheOpBump] != 1 {
		t.Fatalf("cache errors = %v, want bump=1", f.metrics.cacheErrs)
	}
}

func TestCreateWithCacheDisabledDoesNotBump(t *testing.T) {
	opts := defaultOpts
	opts.NegCacheEnabled = false
	f := newFixture(opts)

	mustCreate(t, f, routerA, requestID)
	if f.cache.calls != 0 {
		t.Fatalf("обращений к кэшу = %d, want 0", f.cache.calls)
	}
}

// --- Get ---

func TestGetCommandValidationAndNotFound(t *testing.T) {
	f := newFixture(defaultOpts)

	if _, err := f.svc.Get(context.Background(), "not-a-uuid"); !errors.Is(err, model.ErrInvalidArgument) {
		t.Fatalf("Get с не-UUID = %v, want ErrInvalidArgument", err)
	}
	if _, err := f.svc.Get(context.Background(), "0190f0a2-7c1e-7d4a-9b3e-5f6a7b8c9d0e"); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("Get несуществующей = %v, want ErrNotFound", err)
	}
}

func TestGetCommandReturnsStoredCommand(t *testing.T) {
	f := newFixture(defaultOpts)
	cmd := mustCreate(t, f, routerA, requestID)

	got, err := f.svc.Get(context.Background(), cmd.ID)
	if err != nil || got.ID != cmd.ID || got.Status != model.StatusNew {
		t.Fatalf("Get = %+v, %v", got, err)
	}
}

func TestGetStoreErrorIsUnavailable(t *testing.T) {
	f := newFixture(defaultOpts)
	f.store.getErr = errors.New("connection refused")

	_, err := f.svc.Get(context.Background(), "0190f0a2-7c1e-7d4a-9b3e-5f6a7b8c9d0e")
	if !errors.Is(err, model.ErrStorageUnavailable) {
		t.Fatalf("Get = %v, want ErrStorageUnavailable", err)
	}
}

// --- Find and Cancel ---

func TestFindByRequestIDAndCancelAreIdempotent(t *testing.T) {
	f := newFixture(defaultOpts)
	created := mustCreate(t, f, routerA, requestID)
	found, err := f.svc.FindByRequestID(context.Background(), routerA, requestID)
	if err != nil || found.ID != created.ID || found.Status != model.StatusNew {
		t.Fatalf("FindByRequestID = %+v, %v", found, err)
	}
	cancelled, err := f.svc.Cancel(context.Background(), created.ID)
	if err != nil || cancelled.Status != model.StatusCancelled || cancelled.FinishedAt.IsZero() {
		t.Fatalf("Cancel = %+v, %v", cancelled, err)
	}
	again, err := f.svc.Cancel(context.Background(), created.ID)
	if err != nil || again.Status != model.StatusCancelled || again.ID != created.ID {
		t.Fatalf("повтор Cancel = %+v, %v", again, err)
	}
}

func TestCancelRejectsIssuedAndUnknown(t *testing.T) {
	f := newFixture(defaultOpts)
	cmd := issued(t, f, routerA, requestID)
	if _, err := f.svc.Cancel(context.Background(), cmd.ID); !errors.Is(err, model.ErrAlreadyIssued) {
		t.Fatalf("Cancel SENT = %v, want ErrAlreadyIssued", err)
	}
	if _, err := f.svc.Cancel(context.Background(), sampleUUID); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("Cancel unknown = %v, want ErrNotFound", err)
	}
}

func TestFindByRequestIDValidationAndNotFound(t *testing.T) {
	f := newFixture(defaultOpts)
	if _, err := f.svc.FindByRequestID(context.Background(), "bad router", requestID); !errors.Is(err, model.ErrInvalidArgument) {
		t.Fatalf("invalid router = %v", err)
	}
	if _, err := f.svc.FindByRequestID(context.Background(), routerA, "bad request id"); !errors.Is(err, model.ErrInvalidArgument) {
		t.Fatalf("invalid request = %v", err)
	}
	if _, err := f.svc.FindByRequestID(context.Background(), routerA, requestID); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("missing = %v", err)
	}
}

// --- Report ---

const sampleUUID = "0190f0a2-7c1e-7d4a-9b3e-5f6a7b8c9d0e"

// issued создаёт команду и выдаёт её роутеру (SENT).
func issued(t *testing.T, f *fixture, router, req string) model.Command {
	t.Helper()
	mustCreate(t, f, router, req)
	res, err := f.svc.Poll(context.Background(), router)
	if err != nil || res.Command == nil {
		t.Fatalf("Poll (выдача) = %+v, %v", res, err)
	}
	return *res.Command
}

func TestReportSuccessAppliesAndCountsCompletion(t *testing.T) {
	f := newFixture(defaultOpts)
	cmd := issued(t, f, routerA, requestID)

	got, applied, err := f.svc.Report(context.Background(), routerA, cmd.ID, model.OutcomeSuccess, "готово")
	if err != nil || !applied {
		t.Fatalf("Report = applied %v, err %v", applied, err)
	}
	if got.Status != model.StatusSuccess || got.FinishedAt.IsZero() || got.ResultMessage != "готово" {
		t.Fatalf("команда = %+v", got)
	}
	if f.metrics.completion[model.OutcomeSuccess] != 1 {
		t.Fatalf("completion = %v, want SUCCESS=1", f.metrics.completion)
	}
}

func TestReportFailedKeepsRouterFailedReason(t *testing.T) {
	f := newFixture(defaultOpts)
	cmd := issued(t, f, routerA, requestID)

	got, applied, err := f.svc.Report(context.Background(), routerA, cmd.ID, model.OutcomeFailed, "нет места")
	if err != nil || !applied {
		t.Fatalf("Report = applied %v, err %v", applied, err)
	}
	if got.Status != model.StatusFailed || got.FailureReason != model.FailureRouterFailed {
		t.Fatalf("статус %s причина %s", got.Status, got.FailureReason)
	}
}

func TestReportOnNewIsPreconditionWithoutWrite(t *testing.T) {
	f := newFixture(defaultOpts)
	cmd := mustCreate(t, f, routerA, requestID)

	_, applied, err := f.svc.Report(context.Background(), routerA, cmd.ID, model.OutcomeSuccess, "")
	if !errors.Is(err, model.ErrCommandNotIssued) || applied {
		t.Fatalf("Report на NEW = applied %v, err %v; want ErrCommandNotIssued", applied, err)
	}
	if got := f.store.cmds[cmd.ID].Status; got != model.StatusNew {
		t.Fatalf("статус команды NEW изменился на %s", got)
	}
}

func TestReportForeignOrUnknownIsNotFound(t *testing.T) {
	f := newFixture(defaultOpts)
	cmd := issued(t, f, routerA, requestID)

	_, _, err := f.svc.Report(context.Background(), routerB, cmd.ID, model.OutcomeSuccess, "")
	if !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("чужая команда = %v, want ErrNotFound", err)
	}
	_, _, err = f.svc.Report(context.Background(), routerA, sampleUUID, model.OutcomeSuccess, "")
	if !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("несуществующая = %v, want ErrNotFound", err)
	}
	if got := f.store.cmds[cmd.ID].Status; got != model.StatusSent {
		t.Fatalf("статус чужой команды изменился: %s", got)
	}
}

func TestReportRepeatDoesNotChangeFinalStatus(t *testing.T) {
	f := newFixture(defaultOpts)
	cmd := issued(t, f, routerA, requestID)
	if _, _, err := f.svc.Report(context.Background(), routerA, cmd.ID, model.OutcomeSuccess, "первый"); err != nil {
		t.Fatalf("первый ответ: %v", err)
	}
	got, applied, err := f.svc.Report(context.Background(), routerA, cmd.ID, model.OutcomeFailed, "второй")
	if err != nil || applied {
		t.Fatalf("повтор = applied %v, err %v; want applied=false", applied, err)
	}
	if got.Status != model.StatusSuccess || got.ResultMessage != "первый" {
		t.Fatalf("итог изменился: %+v", got)
	}
	if stored := f.store.cmds[cmd.ID]; stored.Status != model.StatusSuccess || stored.ResultMessage != "первый" {
		t.Fatalf("запись в хранилище изменилась на повторе: %+v", stored)
	}
	if f.metrics.late != 0 {
		t.Fatalf("late reports = %d для SUCCESS, want 0", f.metrics.late)
	}
}

func TestReportLateAfterTimeoutCountsLateReport(t *testing.T) {
	f := newFixture(defaultOpts)
	cmd := issued(t, f, routerA, requestID)
	// проход зависших перевёл команду в FAILED(TIMEOUT)
	stored := f.store.cmds[cmd.ID]
	expired, _ := stored.Expire(f.clock.now)
	*stored = expired

	got, applied, err := f.svc.Report(context.Background(), routerA, cmd.ID, model.OutcomeSuccess, "поздно")
	if err != nil || applied {
		t.Fatalf("поздний ответ = applied %v, err %v; want applied=false, без ошибки", applied, err)
	}
	if got.Status != model.StatusFailed || got.FailureReason != model.FailureTimeout {
		t.Fatalf("итог = %s %s, want FAILED TIMEOUT", got.Status, got.FailureReason)
	}
	if f.metrics.late != 1 {
		t.Fatalf("late reports = %d, want 1", f.metrics.late)
	}
}

// Гонка: проход зависших перевёл команду между чтением и условной записью итога.
func TestReportLostRaceReturnsCurrentStateAndCountsLate(t *testing.T) {
	f := newFixture(defaultOpts)
	cmd := issued(t, f, routerA, requestID)
	f.store.beforeReport = func(id string) {
		stored := f.store.cmds[id]
		expired, _ := stored.Expire(f.clock.now)
		*stored = expired
	}

	got, applied, err := f.svc.Report(context.Background(), routerA, cmd.ID, model.OutcomeSuccess, "")
	if err != nil || applied {
		t.Fatalf("Report = applied %v, err %v; want applied=false", applied, err)
	}
	if got.Status != model.StatusFailed || got.FailureReason != model.FailureTimeout {
		t.Fatalf("ответ = %s %s, want текущий FAILED TIMEOUT", got.Status, got.FailureReason)
	}
	if f.metrics.late != 1 {
		t.Fatalf("late reports = %d, want 1", f.metrics.late)
	}
}

func TestReportValidation(t *testing.T) {
	tests := []struct {
		name  string
		cmdID string
		out   model.Outcome
		msg   string
		field string
	}{
		{"UNSPECIFIED outcome", sampleUUID, "", "", "outcome"},
		{"message 1025 символов", sampleUUID, model.OutcomeSuccess, strings.Repeat("a", 1025), "message"},
		{"command_id не UUID", "x", model.OutcomeSuccess, "", "command_id"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(defaultOpts)
			_, _, err := f.svc.Report(context.Background(), routerA, tt.cmdID, tt.out, tt.msg)
			var fe *model.InvalidFieldError
			if !errors.As(err, &fe) || fe.Field != tt.field {
				t.Fatalf("Report = %v, want поле %s", err, tt.field)
			}
			if len(*f.log) != 0 {
				t.Fatalf("хранилище вызвано при неверном вводе: %v", *f.log)
			}
		})
	}
}

func TestReportMessageLimitCountsCharacters(t *testing.T) {
	f := newFixture(defaultOpts)
	cmd := issued(t, f, routerA, requestID)
	// 1024 кириллических символа — допустимо
	if _, applied, err := f.svc.Report(context.Background(), routerA, cmd.ID, model.OutcomeFailed, strings.Repeat("ж", 1024)); err != nil || !applied {
		t.Fatalf("Report с 1024 символами = applied %v, err %v", applied, err)
	}
}

// Обычный ответ — одно обращение к хранилищу (data-model.md «Ответ»: UPDATE, при нуле строк — SELECT).
func TestReportNormalIsOneStoreCall(t *testing.T) {
	f := newFixture(defaultOpts)
	cmd := issued(t, f, routerA, requestID)
	*f.log = (*f.log)[:0]

	if _, applied, err := f.svc.Report(context.Background(), routerA, cmd.ID, model.OutcomeSuccess, "готово"); err != nil || !applied {
		t.Fatalf("Report = applied %v, err %v", applied, err)
	}
	if n := countStoreCalls(*f.log); n != 1 {
		t.Fatalf("обращений к хранилищу = %d (%v), want 1", n, *f.log)
	}
}

// --- Ошибки хранилища ---

func TestMethodsReturnUnavailableOnStoreError(t *testing.T) {
	f := newFixture(defaultOpts)
	cmd := issued(t, f, routerA, requestID)
	f.store.reportErr = errors.New("connection refused")

	if _, _, err := f.svc.Report(context.Background(), routerA, cmd.ID, model.OutcomeSuccess, ""); !errors.Is(err, model.ErrStorageUnavailable) {
		t.Fatalf("Report = %v, want ErrStorageUnavailable", err)
	}
}

func TestReportWriteErrorIsUnavailable(t *testing.T) {
	f := newFixture(defaultOpts)
	cmd := issued(t, f, routerA, requestID)
	f.store.reportErr = errors.New("connection refused")

	if _, _, err := f.svc.Report(context.Background(), routerA, cmd.ID, model.OutcomeSuccess, ""); !errors.Is(err, model.ErrStorageUnavailable) {
		t.Fatalf("Report = %v, want ErrStorageUnavailable", err)
	}
}

func countStoreCalls(log []string) int {
	n := 0
	for _, c := range log {
		if strings.HasPrefix(c, "store.") {
			n++
		}
	}
	return n
}

func countCalls(log []string, op string) int {
	n := 0
	for _, c := range log {
		if c == op {
			n++
		}
	}
	return n
}
