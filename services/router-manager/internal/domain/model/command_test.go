package model

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

var t0 = time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

const validUUID = "0190f0a2-7c1e-7d4a-9b3e-5f6a7b8c9d0e"

func TestValidateRouterID(t *testing.T) {
	tests := []struct {
		name string
		id   string
		ok   bool
	}{
		{"простой идентификатор", "r-1", true},
		{"точки и подчёркивания", "A.b_c", true},
		{"ровно 64 символа", strings.Repeat("a", 64), true},
		{"65 символов", strings.Repeat("a", 65), false},
		{"пустой", "", false},
		{"начинается с точки", ".router", false},
		{"начинается с дефиса", "-router", false},
		{"пробел", "router 1", false},
		{"кириллица", "роутер", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateRouterID(tt.id)
			if (err == nil) != tt.ok {
				t.Fatalf("ValidateRouterID(%q) = %v, want ok=%v", tt.id, err, tt.ok)
			}
			if err != nil && !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("ошибка не относится к ErrInvalidArgument: %v", err)
			}
		})
	}
}

func TestValidateCommandID(t *testing.T) {
	tests := []struct {
		name string
		id   string
		ok   bool
	}{
		{"UUID в нижнем регистре", validUUID, true},
		{"UUID в верхнем регистре", strings.ToUpper(validUUID), true},
		{"не UUID", "not-a-uuid", false},
		{"без дефисов", strings.ReplaceAll(validUUID, "-", ""), false},
		{"в фигурных скобках", "{" + validUUID + "}", false},
		{"пустой", "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateCommandID(tt.id)
			if (err == nil) != tt.ok {
				t.Fatalf("ValidateCommandID(%q) = %v, want ok=%v", tt.id, err, tt.ok)
			}
		})
	}
}

func TestValidateOutcome(t *testing.T) {
	tests := []struct {
		name string
		out  Outcome
		ok   bool
	}{
		{"UNSPECIFIED", "", false},
		{"SUCCESS", OutcomeSuccess, true},
		{"FAILED", OutcomeFailed, true},
		{"неизвестное значение", Outcome("MAYBE"), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.out.Valid(); got != tt.ok {
				t.Fatalf("Valid(%q) = %v, want %v", tt.out, got, tt.ok)
			}
		})
	}
}

func TestValidateNewCommand(t *testing.T) {
	tests := []struct {
		name  string
		in    NewCommand
		field string // пустое — ожидается успех
	}{
		{
			name: "REBOOT без параметров",
			in:   NewCommand{RouterID: "r1", Type: TypeReboot, RequestID: "req-1"},
		},
		{
			name:  "REBOOT с параметром",
			in:    NewCommand{RouterID: "r1", Type: TypeReboot, Params: map[string]string{"x": "1"}, RequestID: "req-1"},
			field: "params",
		},
		{
			name: "UPDATE_AGENT с version",
			in:   NewCommand{RouterID: "r1", Type: TypeUpdateAgent, Params: map[string]string{"version": "1.2.3+build.4-rc"}, RequestID: "req-1"},
		},
		{
			name:  "UPDATE_AGENT без version",
			in:    NewCommand{RouterID: "r1", Type: TypeUpdateAgent, RequestID: "req-1"},
			field: "params",
		},
		{
			name:  "UPDATE_AGENT с пустым version",
			in:    NewCommand{RouterID: "r1", Type: TypeUpdateAgent, Params: map[string]string{"version": ""}, RequestID: "req-1"},
			field: "params",
		},
		{
			name:  "UPDATE_AGENT с лишним ключом",
			in:    NewCommand{RouterID: "r1", Type: TypeUpdateAgent, Params: map[string]string{"version": "1.0", "url": "x"}, RequestID: "req-1"},
			field: "params",
		},
		{
			name:  "version с пробелом",
			in:    NewCommand{RouterID: "r1", Type: TypeUpdateAgent, Params: map[string]string{"version": "1 0"}, RequestID: "req-1"},
			field: "params",
		},
		{
			name: "version 32 символа",
			in:   NewCommand{RouterID: "r1", Type: TypeUpdateAgent, Params: map[string]string{"version": strings.Repeat("1", 32)}, RequestID: "req-1"},
		},
		{
			name:  "version 33 символа",
			in:    NewCommand{RouterID: "r1", Type: TypeUpdateAgent, Params: map[string]string{"version": strings.Repeat("1", 33)}, RequestID: "req-1"},
			field: "params",
		},
		{
			name:  "тип не указан",
			in:    NewCommand{RouterID: "r1", RequestID: "req-1"},
			field: "type",
		},
		{
			name:  "неизвестный тип",
			in:    NewCommand{RouterID: "r1", Type: CommandType("SHUTDOWN"), RequestID: "req-1"},
			field: "type",
		},
		{
			name:  "пустой router_id",
			in:    NewCommand{Type: TypeReboot, RequestID: "req-1"},
			field: "router_id",
		},
		{
			name:  "пустой request_id",
			in:    NewCommand{RouterID: "r1", Type: TypeReboot},
			field: "request_id",
		},
		{
			name: "request_id 128 символов",
			in:   NewCommand{RouterID: "r1", Type: TypeReboot, RequestID: strings.Repeat("a", 128)},
		},
		{
			name:  "request_id 129 символов",
			in:    NewCommand{RouterID: "r1", Type: TypeReboot, RequestID: strings.Repeat("a", 129)},
			field: "request_id",
		},
		{
			name:  "request_id с пробелом",
			in:    NewCommand{RouterID: "r1", Type: TypeReboot, RequestID: "req 1"},
			field: "request_id",
		},
		{
			name: "request_id с допустимыми символами",
			in:   NewCommand{RouterID: "r1", Type: TypeReboot, RequestID: "a.b_c:d-9"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.in.Validate()
			if tt.field == "" {
				if err != nil {
					t.Fatalf("Validate() = %v, want nil", err)
				}
				return
			}
			var fe *InvalidFieldError
			if !errors.As(err, &fe) {
				t.Fatalf("Validate() = %v, want InvalidFieldError поле %q", err, tt.field)
			}
			if fe.Field != tt.field {
				t.Fatalf("поле = %q, want %q", fe.Field, tt.field)
			}
			if fe.Rule == "" {
				t.Fatalf("правило пустое")
			}
			if !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("errors.Is(ErrInvalidArgument) = false")
			}
		})
	}
}

func TestValidateMessage(t *testing.T) {
	tests := []struct {
		name string
		msg  string
		ok   bool
	}{
		{"пусто", "", true},
		{"1024 латинских символа", strings.Repeat("a", 1024), true},
		{"1025 символов", strings.Repeat("a", 1025), false},
		// 1024 кириллических символа — 2048 байт: лимит считается в символах
		{"1024 кириллических символа", strings.Repeat("ж", 1024), true},
		{"1025 кириллических символов", strings.Repeat("ж", 1025), false},
		{"некорректный UTF-8", "\xff\xfe", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateMessage(tt.msg)
			if (err == nil) != tt.ok {
				t.Fatalf("ValidateMessage = %v, want ok=%v", err, tt.ok)
			}
			if err != nil {
				var fe *InvalidFieldError
				if !errors.As(err, &fe) || fe.Field != "message" {
					t.Fatalf("ошибка без поля message: %v", err)
				}
			}
		})
	}
}

func TestCommandStatusFinal(t *testing.T) {
	tests := map[Status]bool{
		StatusNew:     false,
		StatusSent:    false,
		StatusSuccess: true,
		StatusFailed:  true,
	}
	for s, want := range tests {
		if got := s.Final(); got != want {
			t.Fatalf("%s.Final() = %v, want %v", s, got, want)
		}
	}
}

// TestCommandTransitions — все пары «статус × событие» таблицы «Переходы статусов» data-model.md.
func TestCommandTransitions(t *testing.T) {
	newCmd := func() Command {
		return Command{ID: validUUID, RouterID: "r1", Type: TypeReboot, Status: StatusNew}
	}
	sent := func() Command {
		c := newCmd()
		c.Status = StatusSent
		c.SentAt = t0
		return c
	}
	success := func() Command {
		c := sent()
		c.Status = StatusSuccess
		c.FinishedAt = t0
		return c
	}
	failedRouter := func() Command {
		c := sent()
		c.Status = StatusFailed
		c.FailureReason = FailureRouterFailed
		c.FinishedAt = t0
		return c
	}
	failedTimeout := func() Command {
		c := sent()
		c.Status = StatusFailed
		c.FailureReason = FailureTimeout
		c.FinishedAt = t0
		return c
	}

	type event func(c Command) (Command, bool, error)
	issue := func(c Command) (Command, bool, error) { r, ok := c.Issue(t0); return r, ok, nil }
	expire := func(c Command) (Command, bool, error) { r, ok := c.Expire(t0); return r, ok, nil }
	reportOK := func(c Command) (Command, bool, error) { return c.Report(OutcomeSuccess, "готово", t0) }
	reportFail := func(c Command) (Command, bool, error) { return c.Report(OutcomeFailed, "сбой", t0) }

	tests := []struct {
		name        string
		start       func() Command
		ev          event
		wantStatus  Status
		wantReason  FailureReason
		wantApplied bool
		wantErr     error
	}{
		// NEW
		{"NEW: выдача → SENT", newCmd, issue, StatusSent, "", true, nil},
		{"NEW: ответ SUCCESS → отказ FAILED_PRECONDITION", newCmd, reportOK, StatusNew, "", false, ErrCommandNotIssued},
		{"NEW: ответ FAILED → отказ FAILED_PRECONDITION", newCmd, reportFail, StatusNew, "", false, ErrCommandNotIssued},
		{"NEW: проход зависших — без изменений", newCmd, expire, StatusNew, "", false, nil},
		// SENT
		{"SENT: повторная выдача — без изменений", sent, issue, StatusSent, "", false, nil},
		{"SENT: ответ SUCCESS → SUCCESS, applied", sent, reportOK, StatusSuccess, "", true, nil},
		{"SENT: ответ FAILED → FAILED ROUTER_FAILED, applied", sent, reportFail, StatusFailed, FailureRouterFailed, true, nil},
		{"SENT: проход зависших → FAILED TIMEOUT, applied", sent, expire, StatusFailed, FailureTimeout, true, nil},
		// SUCCESS
		{"SUCCESS: выдача — без изменений", success, issue, StatusSuccess, "", false, nil},
		{"SUCCESS: ответ SUCCESS — без изменений", success, reportOK, StatusSuccess, "", false, nil},
		{"SUCCESS: ответ FAILED — без изменений", success, reportFail, StatusSuccess, "", false, nil},
		{"SUCCESS: проход зависших — без изменений", success, expire, StatusSuccess, "", false, nil},
		// FAILED ROUTER_FAILED
		{"FAILED(ROUTER_FAILED): выдача — без изменений", failedRouter, issue, StatusFailed, FailureRouterFailed, false, nil},
		{"FAILED(ROUTER_FAILED): ответ SUCCESS — без изменений", failedRouter, reportOK, StatusFailed, FailureRouterFailed, false, nil},
		{"FAILED(ROUTER_FAILED): ответ FAILED — без изменений", failedRouter, reportFail, StatusFailed, FailureRouterFailed, false, nil},
		{"FAILED(ROUTER_FAILED): проход зависших — без изменений", failedRouter, expire, StatusFailed, FailureRouterFailed, false, nil},
		// FAILED TIMEOUT: поздний ответ не меняет итог
		{"FAILED(TIMEOUT): выдача — без изменений", failedTimeout, issue, StatusFailed, FailureTimeout, false, nil},
		{"FAILED(TIMEOUT): поздний ответ SUCCESS — без изменений", failedTimeout, reportOK, StatusFailed, FailureTimeout, false, nil},
		{"FAILED(TIMEOUT): поздний ответ FAILED — без изменений", failedTimeout, reportFail, StatusFailed, FailureTimeout, false, nil},
		{"FAILED(TIMEOUT): проход зависших — без изменений", failedTimeout, expire, StatusFailed, FailureTimeout, false, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			start := tt.start()
			got, applied, err := tt.ev(start)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("ошибка = %v, want %v", err, tt.wantErr)
			}
			if applied != tt.wantApplied {
				t.Fatalf("applied = %v, want %v", applied, tt.wantApplied)
			}
			if got.Status != tt.wantStatus {
				t.Fatalf("статус = %s, want %s", got.Status, tt.wantStatus)
			}
			if got.FailureReason != tt.wantReason {
				t.Fatalf("причина = %q, want %q", got.FailureReason, tt.wantReason)
			}
			if !tt.wantApplied && !reflect.DeepEqual(got, start) {
				t.Fatalf("без применения команда изменилась: %+v → %+v", start, got)
			}
		})
	}
}

func TestReportFillsFieldsOnSent(t *testing.T) {
	c := Command{ID: validUUID, RouterID: "r1", Type: TypeUpdateAgent, Status: StatusSent, SentAt: t0}
	got, applied, err := c.Report(OutcomeFailed, "не хватает места", t0.Add(time.Second))
	if err != nil || !applied {
		t.Fatalf("Report = applied %v, err %v", applied, err)
	}
	if got.Status != StatusFailed || got.FailureReason != FailureRouterFailed {
		t.Fatalf("статус %s причина %q", got.Status, got.FailureReason)
	}
	if got.ResultMessage != "не хватает места" {
		t.Fatalf("текст роутера = %q", got.ResultMessage)
	}
	if !got.FinishedAt.Equal(t0.Add(time.Second)) {
		t.Fatalf("finished_at = %v", got.FinishedAt)
	}
}

func TestReportRejectsUnspecifiedOutcome(t *testing.T) {
	c := Command{Status: StatusSent}
	_, _, err := c.Report("", "", t0)
	var fe *InvalidFieldError
	if !errors.As(err, &fe) || fe.Field != "outcome" {
		t.Fatalf("Report с пустым outcome = %v, want InvalidFieldError по outcome", err)
	}
}
