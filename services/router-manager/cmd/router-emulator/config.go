package main

import (
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/gluhov-d/iot-platform/services/router-manager/emulator"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

// lookupFunc — источник переменных окружения; в программе — os.LookupEnv, в тестах — словарь.
type lookupFunc func(string) (string, bool)

// runtimeConf — параметры, которые нужны программе, но не флоту.
type runtimeConf struct {
	target      string // EMULATOR_TARGET, например dns:///router-manager:9090
	metricsPort string // EMULATOR_METRICS_PORT
}

// required читает переменную; пустая или отсутствующая — ошибка с её именем. Значения в ошибку не попадают.
func required(lookup lookupFunc, name string) (string, error) {
	v, ok := lookup(name)
	if !ok || v == "" {
		return "", fmt.Errorf("переменная %s не задана", name)
	}
	return v, nil
}

// loadSettings читает параметры FR-020. Значений по умолчанию нет; старт дробит интервал опроса по роутерам
// (StartJitter = PollInterval), зерно генератора передаёт вызывающий.
func loadSettings(lookup lookupFunc, seed int64) (emulator.Settings, runtimeConf, error) {
	var set emulator.Settings
	var rc runtimeConf
	var err error
	var raw string

	if set.Mode, err = required(lookup, "EMULATOR_MODE"); err != nil {
		return set, rc, err
	}
	if set.Mode != emulator.ModePoll && set.Mode != emulator.ModeWatch {
		return set, rc, errors.New("переменная EMULATOR_MODE: нужно poll или watch")
	}
	if raw, err = required(lookup, "EMULATOR_ROUTERS"); err != nil {
		return set, rc, err
	}
	if set.Routers, err = strconv.Atoi(raw); err != nil {
		return set, rc, errors.New("переменная EMULATOR_ROUTERS: нужно целое число")
	}
	if raw, err = required(lookup, "EMULATOR_POLL_INTERVAL"); err != nil {
		return set, rc, err
	}
	if set.PollInterval, err = time.ParseDuration(raw); err != nil {
		return set, rc, errors.New("переменная EMULATOR_POLL_INTERVAL: нужна длительность, например 10s")
	}
	if raw, err = required(lookup, "EMULATOR_EXEC_DELAY"); err != nil {
		return set, rc, err
	}
	if set.ExecDelay, err = time.ParseDuration(raw); err != nil {
		return set, rc, errors.New("переменная EMULATOR_EXEC_DELAY: нужна длительность, например 2s")
	}
	if raw, err = required(lookup, "EMULATOR_CALL_TIMEOUT"); err != nil {
		return set, rc, err
	}
	if set.CallTimeout, err = time.ParseDuration(raw); err != nil {
		return set, rc, errors.New("переменная EMULATOR_CALL_TIMEOUT: нужна длительность, например 5s")
	}
	if raw, err = required(lookup, "EMULATOR_WATCH_STREAM_TIMEOUT"); err != nil {
		return set, rc, err
	}
	if set.WatchTimeout, err = time.ParseDuration(raw); err != nil {
		return set, rc, errors.New("переменная EMULATOR_WATCH_STREAM_TIMEOUT: нужна длительность, например 11m")
	}
	if raw, err = required(lookup, "EMULATOR_FAILURE_RATE"); err != nil {
		return set, rc, err
	}
	if set.FailureRate, err = strconv.ParseFloat(raw, 64); err != nil {
		return set, rc, errors.New("переменная EMULATOR_FAILURE_RATE: нужно число от 0 до 1")
	}
	if raw, err = required(lookup, "EMULATOR_SILENT_RATE"); err != nil {
		return set, rc, err
	}
	if set.SilentRate, err = strconv.ParseFloat(raw, 64); err != nil {
		return set, rc, errors.New("переменная EMULATOR_SILENT_RATE: нужно число от 0 до 1")
	}
	if set.Prefix, err = required(lookup, "EMULATOR_ROUTER_PREFIX"); err != nil {
		return set, rc, err
	}
	if rc.target, err = required(lookup, "EMULATOR_TARGET"); err != nil {
		return set, rc, err
	}
	if raw, err = required(lookup, "EMULATOR_METRICS_PORT"); err != nil {
		return set, rc, err
	}
	if p, perr := strconv.Atoi(raw); perr != nil || p < 1 || p > 65535 {
		return set, rc, errors.New("переменная EMULATOR_METRICS_PORT: нужен порт 1–65535")
	}
	rc.metricsPort = raw

	set.StartJitter = set.PollInterval
	set.Seed = seed
	if err := validateSettings(set); err != nil {
		return set, rc, err
	}
	return set, rc, nil
}

// validateSettings — проверки флота; текст ошибки флота уже назван по смыслу, имя переменной добавляем здесь.
func validateSettings(set emulator.Settings) error {
	if set.Routers <= 0 {
		return errors.New("переменная EMULATOR_ROUTERS: число должно быть больше нуля")
	}
	if set.PollInterval <= 0 {
		return errors.New("переменная EMULATOR_POLL_INTERVAL: должна быть положительной")
	}
	if set.CallTimeout <= 0 {
		return errors.New("переменная EMULATOR_CALL_TIMEOUT: должна быть положительной")
	}
	if set.WatchTimeout <= 0 {
		return errors.New("переменная EMULATOR_WATCH_STREAM_TIMEOUT: должна быть положительной")
	}
	if set.ExecDelay < 0 {
		return errors.New("переменная EMULATOR_EXEC_DELAY: не может быть отрицательной")
	}
	if !(set.FailureRate >= 0 && set.FailureRate <= 1) {
		return errors.New("переменная EMULATOR_FAILURE_RATE: число от 0 до 1")
	}
	if !(set.SilentRate >= 0 && set.SilentRate <= 1) {
		return errors.New("переменная EMULATOR_SILENT_RATE: число от 0 до 1")
	}
	if set.FailureRate+set.SilentRate > 1 {
		return errors.New("переменные EMULATOR_FAILURE_RATE и EMULATOR_SILENT_RATE вместе больше 1")
	}
	return nil
}

// loadKeyring читает ключи подписи тем же форматом, что сервис (ROUTER_AUTH_*). Эмулятор знает мастер-ключ:
// так задано для стенда (ADR-0023); ключ в ошибках не печатается.
func loadKeyring(lookup lookupFunc) (routerauth.Keyring, error) {
	rawKeys, err := required(lookup, "ROUTER_AUTH_KEYS")
	if err != nil {
		return routerauth.Keyring{}, err
	}
	current, err := required(lookup, "ROUTER_AUTH_CURRENT_KEY_ID")
	if err != nil {
		return routerauth.Keyring{}, err
	}
	rawSkew, err := required(lookup, "ROUTER_AUTH_MAX_SKEW")
	if err != nil {
		return routerauth.Keyring{}, err
	}
	skew, err := time.ParseDuration(rawSkew)
	if err != nil {
		return routerauth.Keyring{}, errors.New("переменная ROUTER_AUTH_MAX_SKEW: нужна длительность, например 60s")
	}
	keys, err := parseKeys(rawKeys)
	if err != nil {
		return routerauth.Keyring{}, err
	}
	kr, err := routerauth.NewKeyring(keys, current, skew)
	if err != nil {
		return routerauth.Keyring{}, fmt.Errorf("ROUTER_AUTH_*: %w", err)
	}
	return kr, nil
}

// parseKeys разбирает ROUTER_AUTH_KEYS: id:base64[,id:base64]; ошибка не печатает значение.
func parseKeys(raw string) (map[string][]byte, error) {
	keys := map[string][]byte{}
	for _, part := range strings.Split(raw, ",") {
		id, enc, ok := strings.Cut(strings.TrimSpace(part), ":")
		if !ok || id == "" {
			return nil, errors.New("переменная ROUTER_AUTH_KEYS: формат id:base64[,id:base64]")
		}
		key, err := base64.StdEncoding.DecodeString(enc)
		if err != nil || len(key) == 0 {
			return nil, errors.New("переменная ROUTER_AUTH_KEYS: ключ должен быть непустой строкой base64")
		}
		keys[id] = key
	}
	return keys, nil
}
