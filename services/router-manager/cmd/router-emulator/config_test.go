package main

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

// Тестовый ключ — не ключ стенда.
var testKey = base64.StdEncoding.EncodeToString([]byte("тестовый-ключ-для-unit-тестов"))

// fullEnv — полный набор переменных эмулятора и подписи.
func fullEnv() map[string]string {
	return map[string]string{
		"EMULATOR_MODE":                 "poll",
		"EMULATOR_ROUTERS":              "20",
		"EMULATOR_POLL_INTERVAL":        "10s",
		"EMULATOR_EXEC_DELAY":           "2s",
		"EMULATOR_CALL_TIMEOUT":         "5s",
		"EMULATOR_WATCH_STREAM_TIMEOUT": "11m",
		"EMULATOR_FAILURE_RATE":         "0.1",
		"EMULATOR_SILENT_RATE":          "0.05",
		"EMULATOR_ROUTER_PREFIX":        "emu-router-",
		"EMULATOR_TARGET":               "dns:///router-manager:9090",
		"EMULATOR_METRICS_PORT":         "8082",
		"ROUTER_AUTH_KEYS":              "k1:" + testKey,
		"ROUTER_AUTH_CURRENT_KEY_ID":    "k1",
		"ROUTER_AUTH_MAX_SKEW":          "60s",
	}
}

func lookupOf(env map[string]string) lookupFunc {
	return func(name string) (string, bool) {
		v, ok := env[name]
		return v, ok
	}
}

// TestLoadSettings_ParsesEnvironment: значения из окружения попадают в параметры; старт дробит интервал опроса.
func TestLoadSettings_ParsesEnvironment(t *testing.T) {
	set, rc, err := loadSettings(lookupOf(fullEnv()), 99)
	if err != nil {
		t.Fatalf("loadSettings: %v", err)
	}
	if set.Routers != 20 || set.Prefix != "emu-router-" || set.PollInterval != 10*time.Second ||
		set.ExecDelay != 2*time.Second || set.CallTimeout != 5*time.Second || set.WatchTimeout != 11*time.Minute || set.FailureRate != 0.1 || set.SilentRate != 0.05 {
		t.Errorf("параметры флота: %+v", set)
	}
	if set.StartJitter != set.PollInterval || set.Seed != 99 {
		t.Errorf("сдвиг старта %v, зерно %d", set.StartJitter, set.Seed)
	}
	if rc.target != "dns:///router-manager:9090" || rc.metricsPort != "8082" {
		t.Errorf("цель и порт метрик: %+v", rc)
	}
}

// TestLoadSettings_RequiresEveryVariable: без каждой переменной — ошибка с её именем; значений по умолчанию нет.
func TestLoadSettings_RequiresEveryVariable(t *testing.T) {
	for name := range fullEnv() {
		if strings.HasPrefix(name, "ROUTER_AUTH_") {
			continue
		}
		env := fullEnv()
		delete(env, name)
		_, _, err := loadSettings(lookupOf(env), 1)
		if err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("без %s: ошибка %v, ожидалось имя переменной", name, err)
		}
	}
}

// TestLoadSettings_RejectsBadValues: некорректные значения отвергаются с именем переменной.
func TestLoadSettings_RejectsBadValues(t *testing.T) {
	cases := []struct {
		name, variable, value string
	}{
		{"routers не число", "EMULATOR_ROUTERS", "many"},
		{"routers ноль", "EMULATOR_ROUTERS", "0"},
		{"интервал не длительность", "EMULATOR_POLL_INTERVAL", "10"},
		{"срок потока не длительность", "EMULATOR_WATCH_STREAM_TIMEOUT", "11"},
		{"срок потока ноль", "EMULATOR_WATCH_STREAM_TIMEOUT", "0s"},
		{"отказы больше 1", "EMULATOR_FAILURE_RATE", "1.5"},
		{"молчание не число", "EMULATOR_SILENT_RATE", "x"},
		{"порт вне диапазона", "EMULATOR_METRICS_PORT", "70000"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := fullEnv()
			env[tc.variable] = tc.value
			_, _, err := loadSettings(lookupOf(env), 1)
			if err == nil || !strings.Contains(err.Error(), tc.variable) {
				t.Fatalf("ошибка %v, ожидалось имя %s", err, tc.variable)
			}
		})
	}
	env := fullEnv()
	env["EMULATOR_FAILURE_RATE"], env["EMULATOR_SILENT_RATE"] = "0.7", "0.6"
	if _, _, err := loadSettings(lookupOf(env), 1); err == nil {
		t.Fatalf("отказы + молчание > 1 приняты")
	}
}

// TestLoadKeyring_ErrorsDoNotPrintKey: ошибки ключа не содержат значение ключа.
func TestLoadKeyring_ErrorsDoNotPrintKey(t *testing.T) {
	env := fullEnv()
	env["ROUTER_AUTH_KEYS"] = "k1:не-base64!!" + testKey[:4]
	_, err := loadKeyring(lookupOf(env))
	if err == nil {
		t.Fatalf("испорченный ключ принят")
	}
	if strings.Contains(err.Error(), testKey[:8]) {
		t.Fatalf("ошибка содержит фрагмент ключа: %v", err)
	}
	env = fullEnv()
	env["ROUTER_AUTH_CURRENT_KEY_ID"] = "нет-такого"
	if _, err := loadKeyring(lookupOf(env)); err == nil {
		t.Fatalf("неизвестный текущий ключ принят")
	}
}

// TestRunSign_PrintsHeadersThatVerify: вывод sign проходит Keyring.Verify с тем же ключом (подпись опроса).
func TestRunSign_PrintsHeadersThatVerify(t *testing.T) {
	var out bytes.Buffer
	now := time.Unix(1_800_000_000, 0)
	if err := runSign([]string{"emu-router-1", "PollCommand"}, lookupOf(fullEnv()), &out, now); err != nil {
		t.Fatalf("runSign: %v", err)
	}
	meta := parseHeaders(t, out.String())
	kr, err := loadKeyring(lookupOf(fullEnv()))
	if err != nil {
		t.Fatalf("loadKeyring: %v", err)
	}
	call := routerauth.Call{FullMethod: "/iotplatform.router.v1.RouterAgentService/PollCommand", RouterID: "emu-router-1"}
	if err := kr.Verify(call, meta, now); err != nil {
		t.Fatalf("Verify: %v", err)
	}
}

// FR-027: подпись открытия потока WatchCommands для grpcurl — метод WatchCommands, тело пустое; подпись опроса для потока не годится.
func TestRunSign_WatchCommandsHeadersVerifyOnlyForWatchMethod(t *testing.T) {
	var out bytes.Buffer
	now := time.Unix(1_800_000_000, 0)
	if err := runSign([]string{"emu-router-1", "WatchCommands"}, lookupOf(fullEnv()), &out, now); err != nil {
		t.Fatalf("runSign: %v", err)
	}
	meta := parseHeaders(t, out.String())
	kr, err := loadKeyring(lookupOf(fullEnv()))
	if err != nil {
		t.Fatalf("loadKeyring: %v", err)
	}
	watch := routerauth.Call{FullMethod: "/iotplatform.router.v1.RouterAgentService/WatchCommands", RouterID: "emu-router-1"}
	if err := kr.Verify(watch, meta, now); err != nil {
		t.Fatalf("Verify для WatchCommands: %v", err)
	}
	poll := routerauth.Call{FullMethod: "/iotplatform.router.v1.RouterAgentService/PollCommand", RouterID: "emu-router-1"}
	if err := kr.Verify(poll, meta, now); err == nil {
		t.Fatal("подпись потока принята для PollCommand: метод должен входить в подпись")
	}
	if err := runSign([]string{"emu-router-1", "WatchCommands", "лишнее"}, lookupOf(fullEnv()), &out, now); err == nil {
		t.Fatal("WatchCommands с аргументом тела принят")
	}
}

// TestRunSign_ReportResultCoversBody: подпись ReportResult покрывает command_id, outcome (полное имя) и message.
func TestRunSign_ReportResultCoversBody(t *testing.T) {
	var out bytes.Buffer
	now := time.Unix(1_800_000_000, 0)
	args := []string{"emu-router-2", "ReportResult", "cmd-7", "FAILED", "тест"}
	if err := runSign(args, lookupOf(fullEnv()), &out, now); err != nil {
		t.Fatalf("runSign: %v", err)
	}
	meta := parseHeaders(t, out.String())
	kr, _ := loadKeyring(lookupOf(fullEnv()))
	call := routerauth.Call{
		FullMethod: "/iotplatform.router.v1.RouterAgentService/ReportResult",
		RouterID:   "emu-router-2",
		Body:       routerauth.Body{CommandID: "cmd-7", Outcome: "COMMAND_OUTCOME_FAILED", Message: "тест"},
	}
	if err := kr.Verify(call, meta, now); err != nil {
		t.Fatalf("Verify с полным именем outcome: %v", err)
	}
	call.Body.Message = "другое"
	if err := kr.Verify(call, meta, now); err == nil {
		t.Fatalf("подмена message прошла проверку")
	}
}

// TestRunSign_RejectsBadArguments: неверные аргументы — ошибка, вывода нет.
func TestRunSign_RejectsBadArguments(t *testing.T) {
	cases := map[string][]string{
		"нет метода":              {"emu-router-1"},
		"неизвестный метод":       {"emu-router-1", "Hello"},
		"PollCommand с телом":     {"emu-router-1", "PollCommand", "cmd"},
		"ReportResult без исхода": {"emu-router-1", "ReportResult", "cmd"},
		"неизвестный исход":       {"emu-router-1", "ReportResult", "cmd", "MAYBE"},
		"исход UNSPECIFIED":       {"emu-router-1", "ReportResult", "cmd", "UNSPECIFIED"},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			if err := runSign(args, lookupOf(fullEnv()), &out, time.Now()); err == nil {
				t.Fatalf("аргументы %v приняты", args)
			}
			if out.Len() != 0 {
				t.Fatalf("при ошибке напечатано: %q", out.String())
			}
		})
	}
}

// parseHeaders разбирает строки вида -H 'name: value' в Meta.
func parseHeaders(t *testing.T, s string) routerauth.Meta {
	t.Helper()
	vals := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(s), "\n") {
		if !strings.HasPrefix(line, "-H '") || !strings.HasSuffix(line, "'") {
			t.Fatalf("строка не в формате -H: %q", line)
		}
		body := strings.TrimSuffix(strings.TrimPrefix(line, "-H '"), "'")
		name, value, ok := strings.Cut(body, ": ")
		if !ok {
			t.Fatalf("нет разделителя в заголовке: %q", line)
		}
		vals[name] = value
	}
	return routerauth.Meta{
		RouterID: vals[routerauth.HeaderRouterID],
		TS:       vals[routerauth.HeaderTS],
		Nonce:    vals[routerauth.HeaderNonce],
		KeyID:    vals[routerauth.HeaderKeyID],
		Sig:      vals[routerauth.HeaderSig],
	}
}

// FR-027: способ получения команд — опрос или поток; значения по умолчанию нет.
func TestLoadSettings_Mode(t *testing.T) {
	for _, mode := range []string{"poll", "watch"} {
		env := fullEnv()
		env["EMULATOR_MODE"] = mode
		set, _, err := loadSettings(lookupOf(env), 1)
		if err != nil || set.Mode != mode {
			t.Errorf("EMULATOR_MODE=%s: режим %q, ошибка %v", mode, set.Mode, err)
		}
	}
	for _, bad := range []string{"stream", "WATCH", " watch"} {
		env := fullEnv()
		env["EMULATOR_MODE"] = bad
		if _, _, err := loadSettings(lookupOf(env), 1); err == nil || !strings.Contains(err.Error(), "EMULATOR_MODE") {
			t.Errorf("EMULATOR_MODE=%q: ошибка %v, want отказ с именем переменной", bad, err)
		}
	}
}
