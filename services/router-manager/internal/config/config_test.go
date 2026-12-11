package config

import (
	"encoding/base64"
	"reflect"
	"strings"
	"testing"
	"time"
)

// Тестовые значения: секреты уникальны, чтобы проверять их отсутствие в тексте ошибок.
const (
	testDBPassword    = "pw-unit-7f3a91"
	testKeyValue      = "keymaterial-c81e05"
	testRedisPassword = "redis-unit-4b8e20"
)

func testAuthKeys() string {
	return "k1:" + base64.StdEncoding.EncodeToString([]byte(testKeyValue))
}

// validEnv — полный набор переменных сервиса с значениями стенда (plan.md «Переменные окружения»).
func validEnv() map[string]string {
	return map[string]string{
		"ROUTER_MANAGER_GRPC_PORT":        "9090",
		"ROUTER_MANAGER_METRICS_PORT":     "8081",
		"ROUTER_MANAGER_DB_URL":           "postgres://postgres:5432/iot_commands",
		"ROUTER_MANAGER_DB_USER":          "router_manager",
		"ROUTER_MANAGER_DB_PASSWORD":      testDBPassword,
		"ROUTER_DB_MAX_CONNS":             "16",
		"ROUTER_DB_CONNECT_TIMEOUT":       "2s",
		"ROUTER_REDIS_TIMEOUT":            "100ms",
		"REDIS_SENTINEL_NODES":            "redis-sentinel-1:26379,redis-sentinel-2:26379,redis-sentinel-3:26379",
		"REDIS_SENTINEL_MASTER":           "platform-redis",
		"REDIS_PASSWORD":                  testRedisPassword,
		"ROUTER_NEG_CACHE_ENABLED":        "true",
		"ROUTER_PPROF_ENABLED":            "false",
		"ROUTER_WATCH_FALLBACK_INTERVAL":  "5s",
		"ROUTER_WATCH_MAX_DURATION":       "10m",
		"ROUTER_WATCH_MAX_STREAMS":        "10000",
		"ROUTER_WATCH_SEND_TIMEOUT":       "5s",
		"ROUTER_GRPC_KEEPALIVE_TIME":      "30s",
		"ROUTER_GRPC_KEEPALIVE_TIMEOUT":   "10s",
		"ROUTER_NEG_CACHE_TTL":            "15s",
		"ROUTER_GEN_TTL":                  "1h",
		"ROUTER_REQUEST_TIMEOUT":          "2s",
		"ROUTER_COMMAND_SENT_TIMEOUT":     "60s",
		"ROUTER_STUCK_SCAN_INTERVAL":      "10s",
		"ROUTER_STUCK_SCAN_BATCH":         "100",
		"ROUTER_STATUS_SNAPSHOT_INTERVAL": "15s",
		"ROUTER_AUTH_KEYS":                testAuthKeys(),
		"ROUTER_AUTH_CURRENT_KEY_ID":      "k1",
		"ROUTER_AUTH_MAX_SKEW":            "60s",
		"ROUTER_AUTH_REPLAY_TTL":          "120s",
		"ROUTER_AUTH_MODE_POLL":           "500ms",
		"ROUTER_EVENT_PUBLISH_INTERVAL":   "2s",
		"ROUTER_EVENT_PUBLISH_BATCH":      "100",
		"ROUTER_MANAGER_AUDIENCE":         "router-manager",
		"KEYCLOAK_ISSUER_URI":             "http://localhost:8080/realms/iot-platform",
		"KEYCLOAK_JWK_SET_URI":            "http://keycloak:8080/realms/iot-platform/protocol/openid-connect/certs",
		"KEYCLOAK_JWK_READ_TIMEOUT":       "2s",
		"KEYCLOAK_JWK_REFRESH_INTERVAL":   "1h",
		"JWT_CLOCK_SKEW":                  "30s",
		"ROUTER_GRPC_REFLECTION":          "true",
		"ROUTER_MAX_CONCURRENT_STREAMS":   "1000",
		"ROUTER_SHUTDOWN_TIMEOUT":         "10s",
		"OTEL_EXPORTER_OTLP_ENDPOINT":     "http://alloy:4319",
		"OTEL_SERVICE_NAME":               "router-manager",
		"LOG_LEVEL":                       "INFO",
	}
}

func lookupOf(env map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}
}

func loadWith(t *testing.T, env map[string]string) (Config, error) {
	t.Helper()
	return Load(lookupOf(env))
}

func withEnv(changes map[string]string) map[string]string {
	env := validEnv()
	for k, v := range changes {
		env[k] = v
	}
	return env
}

func TestLoad_ValidEnvironmentFillsConfig(t *testing.T) {
	cfg, err := loadWith(t, validEnv())
	if err != nil {
		t.Fatalf("Load() ошибка на корректном окружении: %v", err)
	}
	if cfg.GRPCPort != 9090 || cfg.MetricsPort != 8081 {
		t.Errorf("порты: получено %d/%d, ожидалось 9090/8081", cfg.GRPCPort, cfg.MetricsPort)
	}
	if cfg.RequestTimeout != 2*time.Second {
		t.Errorf("RequestTimeout = %v, ожидалось 2s", cfg.RequestTimeout)
	}
	if cfg.Keycloak.JWKRefreshInterval != time.Hour {
		t.Errorf("JWKRefreshInterval = %v, ожидался 1h (KEYCLOAK_JWK_REFRESH_INTERVAL)", cfg.Keycloak.JWKRefreshInterval)
	}
	wantNodes := []string{"redis-sentinel-1:26379", "redis-sentinel-2:26379", "redis-sentinel-3:26379"}
	if !reflect.DeepEqual(cfg.Redis.SentinelNodes, wantNodes) || cfg.Redis.MasterName != "platform-redis" ||
		cfg.Redis.Password != testRedisPassword || cfg.Redis.Timeout != 100*time.Millisecond {
		t.Errorf("redis: %+v", cfg.Redis)
	}
	if cfg.NegCache.TTL != 15*time.Second || !cfg.NegCache.Enabled {
		t.Errorf("негативный кэш: %+v", cfg.NegCache)
	}
	if cfg.DB.MaxConns != 16 || cfg.DB.User != "router_manager" || cfg.DB.Password != testDBPassword {
		t.Errorf("база: %+v", cfg.DB)
	}
	if cfg.Auth.CurrentKeyID != "k1" || string(cfg.Auth.Keys["k1"]) != testKeyValue {
		t.Errorf("ключи подписи: current=%q keys=%d", cfg.Auth.CurrentKeyID, len(cfg.Auth.Keys))
	}
	if cfg.Auth.MaxSkew != 60*time.Second || cfg.Auth.ReplayTTL != 120*time.Second {
		t.Errorf("окно подписи: skew=%v replay=%v", cfg.Auth.MaxSkew, cfg.Auth.ReplayTTL)
	}
	if cfg.Auth.ModePoll != 500*time.Millisecond {
		t.Errorf("интервал отметки режима = %v, ожидалось 500ms", cfg.Auth.ModePoll)
	}
	if cfg.Keycloak.Audience != "router-manager" || cfg.Keycloak.ClockSkew != 30*time.Second {
		t.Errorf("токен: %+v", cfg.Keycloak)
	}
	if !cfg.GRPCReflection || cfg.MaxConcurrentStreams != 1000 || cfg.ShutdownTimeout != 10*time.Second {
		t.Errorf("сервер: reflection=%v streams=%d shutdown=%v", cfg.GRPCReflection, cfg.MaxConcurrentStreams, cfg.ShutdownTimeout)
	}
}

// requiredNames — все переменные, которые читает сервис; без любой из них (и с пустым значением) старт невозможен.
func requiredNames() []string {
	names := make([]string, 0, len(validEnv()))
	for k := range validEnv() {
		names = append(names, k)
	}
	return names
}

func TestLoad_MissingVariableIsNamedInError(t *testing.T) {
	for _, name := range requiredNames() {
		t.Run(name, func(t *testing.T) {
			env := validEnv()
			delete(env, name)
			_, err := loadWith(t, env)
			if err == nil {
				t.Fatalf("нет %s: ошибка не возвращена", name)
			}
			if !strings.Contains(err.Error(), name) {
				t.Errorf("ошибка не называет переменную %s: %v", name, err)
			}
		})
	}
}

func TestLoad_EmptyVariableIsNamedInError(t *testing.T) {
	for _, name := range requiredNames() {
		t.Run(name, func(t *testing.T) {
			_, err := loadWith(t, withEnv(map[string]string{name: ""}))
			if err == nil {
				t.Fatalf("%s пусто: ошибка не возвращена", name)
			}
			if !strings.Contains(err.Error(), name) {
				t.Errorf("ошибка не называет переменную %s: %v", name, err)
			}
		})
	}
}

func TestLoad_RedisSentinelNodesListIsTrimmedAndNonEmpty(t *testing.T) {
	tests := []struct {
		name    string
		nodes   string
		want    []string
		wantErr bool
	}{
		{"один узел", "redis-sentinel-1:26379", []string{"redis-sentinel-1:26379"}, false},
		{"пробелы вокруг элементов обрезаются", " a:26379 , b:26379 ", []string{"a:26379", "b:26379"}, false},
		{"пустой элемент — отказ", "a:26379,,b:26379", nil, true},
		{"только пробелы — отказ", "   ", nil, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := loadWith(t, withEnv(map[string]string{"REDIS_SENTINEL_NODES": tt.nodes}))
			if tt.wantErr {
				if err == nil {
					t.Fatalf("REDIS_SENTINEL_NODES=%q: ожидался отказ", tt.nodes)
				}
				if !strings.Contains(err.Error(), "REDIS_SENTINEL_NODES") {
					t.Errorf("ошибка не называет переменную: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("неожиданный отказ: %v", err)
			}
			if !reflect.DeepEqual(cfg.Redis.SentinelNodes, tt.want) {
				t.Errorf("узлы = %q, ожидалось %q", cfg.Redis.SentinelNodes, tt.want)
			}
		})
	}
}

func TestLoad_NegCacheTTLPlusRequestTimeoutMustBeBelow20s(t *testing.T) {
	tests := []struct {
		name    string
		ttl     string
		timeout string
		wantErr bool
	}{
		{"сумма 17 с — допустимо", "15s", "2s", false},
		{"сумма 19.9 с — допустимо", "17900ms", "2s", false},
		{"сумма ровно 20 с — отказ", "18s", "2s", true},
		{"сумма 21 с — отказ", "19s", "2s", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadWith(t, withEnv(map[string]string{
				"ROUTER_NEG_CACHE_TTL":   tt.ttl,
				"ROUTER_REQUEST_TIMEOUT": tt.timeout,
			}))
			if tt.wantErr && err == nil {
				t.Fatalf("TTL %s + срок %s: ожидался отказ при старте", tt.ttl, tt.timeout)
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("TTL %s + срок %s: неожиданный отказ: %v", tt.ttl, tt.timeout, err)
			}
		})
	}
}

func TestLoad_ReplayTTLMustBeAtLeastTwiceMaxSkew(t *testing.T) {
	tests := []struct {
		name    string
		replay  string
		skew    string
		wantErr bool
	}{
		{"120 с при окне 60 с — допустимо", "120s", "60s", false},
		{"119 с при окне 60 с — отказ", "119s", "60s", true},
		{"200 с при окне 100 с — допустимо", "200s", "100s", false},
		{"199 с при окне 100 с — отказ", "199s", "100s", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadWith(t, withEnv(map[string]string{
				"ROUTER_AUTH_REPLAY_TTL": tt.replay,
				"ROUTER_AUTH_MAX_SKEW":   tt.skew,
			}))
			if tt.wantErr && err == nil {
				t.Fatalf("replay %s при окне %s: ожидался отказ", tt.replay, tt.skew)
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("replay %s при окне %s: неожиданный отказ: %v", tt.replay, tt.skew, err)
			}
		})
	}
}

func TestLoad_CurrentKeyIDMustExistInKeys(t *testing.T) {
	k2 := "k2:" + base64.StdEncoding.EncodeToString([]byte("second-key-material"))
	_, err := loadWith(t, withEnv(map[string]string{
		"ROUTER_AUTH_KEYS":           testAuthKeys() + "," + k2,
		"ROUTER_AUTH_CURRENT_KEY_ID": "k3",
	}))
	if err == nil {
		t.Fatal("текущий ключ k3 отсутствует в ROUTER_AUTH_KEYS: ожидался отказ")
	}
	if _, err := loadWith(t, withEnv(map[string]string{
		"ROUTER_AUTH_KEYS":           testAuthKeys() + "," + k2,
		"ROUTER_AUTH_CURRENT_KEY_ID": "k2",
	})); err != nil {
		t.Fatalf("текущий ключ k2 есть в списке: неожиданный отказ: %v", err)
	}
}

func TestLoad_AuthKeysFormat(t *testing.T) {
	k2 := base64.StdEncoding.EncodeToString([]byte("second-key-material"))
	tests := []struct {
		name    string
		keys    string
		wantErr bool
	}{
		{"один ключ", testAuthKeys(), false},
		{"два ключа", "k1:" + base64.StdEncoding.EncodeToString([]byte(testKeyValue)) + ",k2:" + k2, false},
		{"нет двоеточия", "k1" + base64.StdEncoding.EncodeToString([]byte(testKeyValue)), true},
		{"пустой идентификатор", ":" + base64.StdEncoding.EncodeToString([]byte(testKeyValue)), true},
		{"не base64", "k1:%%%-not-base64", true},
		{"пустой ключ", "k1:", true},
		{"повтор идентификатора", testAuthKeys() + "," + testAuthKeys(), true},
		{"пустой элемент списка", testAuthKeys() + ",", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadWith(t, withEnv(map[string]string{"ROUTER_AUTH_KEYS": tt.keys}))
			if tt.wantErr && err == nil {
				t.Fatal("ожидался отказ")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("неожиданный отказ: %v", err)
			}
		})
	}
}

func TestLoad_ParseErrorsDoNotPrintValues(t *testing.T) {
	secretLike := "SECRETVALUE-9d2c"
	tests := map[string]string{
		"ROUTER_AUTH_KEYS":           "k1:" + secretLike + "%%",
		"ROUTER_MANAGER_DB_URL":      "postgres://router_manager:" + secretLike + "@postgres:5432/iot_commands",
		"ROUTER_NEG_CACHE_TTL":       secretLike,
		"ROUTER_DB_MAX_CONNS":        secretLike,
		"ROUTER_GRPC_REFLECTION":     secretLike,
		"ROUTER_MANAGER_DB_PASSWORD": "",
	}
	for name, value := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := loadWith(t, withEnv(map[string]string{name: value}))
			if err == nil {
				t.Fatalf("%s: ожидался отказ", name)
			}
			if strings.Contains(err.Error(), secretLike) {
				t.Errorf("текст ошибки содержит значение: %v", err)
			}
			if !strings.Contains(err.Error(), name) {
				t.Errorf("ошибка не называет переменную %s: %v", name, err)
			}
		})
	}
}

func TestLoad_InvalidScalarValuesAreRejected(t *testing.T) {
	tests := []struct {
		name  string
		value string
	}{
		{"ROUTER_NEG_CACHE_TTL", "15"},
		{"ROUTER_NEG_CACHE_TTL", "-1s"},
		{"ROUTER_DB_MAX_CONNS", "0"},
		{"ROUTER_DB_MAX_CONNS", "abc"},
		{"ROUTER_MANAGER_GRPC_PORT", "70000"},
		{"ROUTER_NEG_CACHE_ENABLED", "yes"},
		{"ROUTER_PPROF_ENABLED", "yes"},
		{"ROUTER_WATCH_FALLBACK_INTERVAL", "0s"},
		{"ROUTER_WATCH_FALLBACK_INTERVAL", "often"},
		{"ROUTER_WATCH_MAX_DURATION", "-1m"},
		{"ROUTER_WATCH_MAX_DURATION", "long"},
		{"ROUTER_WATCH_MAX_STREAMS", "0"},
		{"ROUTER_WATCH_MAX_STREAMS", "many"},
		{"ROUTER_MAX_CONCURRENT_STREAMS", "0"},
		{"ROUTER_MANAGER_DB_URL", "jdbc:postgresql://postgres:5432/iot_commands"},
		{"KEYCLOAK_JWK_REFRESH_INTERVAL", "0s"},
		{"KEYCLOAK_JWK_REFRESH_INTERVAL", "hourly"},
		{"ROUTER_AUTH_MODE_POLL", "0s"},
		{"ROUTER_AUTH_MODE_POLL", "soon"},
	}
	for _, tt := range tests {
		t.Run(tt.name+"="+tt.value, func(t *testing.T) {
			if _, err := loadWith(t, withEnv(map[string]string{tt.name: tt.value})); err == nil {
				t.Fatalf("%s=%q: ожидался отказ", tt.name, tt.value)
			}
		})
	}
}

// ROUTER_AUTH_MODE_POLL: пауза 1,5 × интервал укладывается в половину ROUTER_REQUEST_TIMEOUT (ADR-0023).
func TestLoad_ModePollTimesOnePointFiveMustBeBelowHalfRequestTimeout(t *testing.T) {
	tests := []struct {
		name    string
		poll    string
		timeout string
		wantErr bool
	}{
		{"500 мс при сроке 2 с — допустимо", "500ms", "2s", false},
		{"666 мс при сроке 2 с — допустимо (999 мс < 1 с)", "666ms", "2s", false},
		{"667 мс при сроке 2 с — отказ (1000,5 мс ≥ 1 с)", "667ms", "2s", true},
		{"1 с при сроке 2 с — отказ", "1s", "2s", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadWith(t, withEnv(map[string]string{
				"ROUTER_AUTH_MODE_POLL":  tt.poll,
				"ROUTER_REQUEST_TIMEOUT": tt.timeout,
			}))
			if tt.wantErr {
				if err == nil {
					t.Fatalf("интервал %s при сроке %s: ожидался отказ при старте", tt.poll, tt.timeout)
				}
				if !strings.Contains(err.Error(), "ROUTER_AUTH_MODE_POLL") || !strings.Contains(err.Error(), "ROUTER_REQUEST_TIMEOUT") {
					t.Fatalf("текст ошибки должен называть обе переменные: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("интервал %s при сроке %s: неожиданный отказ: %v", tt.poll, tt.timeout, err)
			}
		})
	}
}

// FR-027: pprof включается переменной ROUTER_PPROF_ENABLED, по умолчанию стенда выключен.
func TestLoad_PprofFlag(t *testing.T) {
	cfg, err := loadWith(t, validEnv())
	if err != nil {
		t.Fatalf("Load() ошибка: %v", err)
	}
	if cfg.PprofEnabled {
		t.Error("PprofEnabled = true при ROUTER_PPROF_ENABLED=false")
	}
	env := validEnv()
	env["ROUTER_PPROF_ENABLED"] = "true"
	cfg, err = loadWith(t, env)
	if err != nil {
		t.Fatalf("Load() ошибка: %v", err)
	}
	if !cfg.PprofEnabled {
		t.Error("PprofEnabled = false при ROUTER_PPROF_ENABLED=true")
	}
}

// FR-027: переменные потоковой выдачи (ADR-0028) читаются без значений по умолчанию.
func TestLoad_WatchSettings(t *testing.T) {
	cfg, err := loadWith(t, validEnv())
	if err != nil {
		t.Fatalf("Load() ошибка: %v", err)
	}
	w := cfg.Watch
	if w.FallbackInterval != 5*time.Second || w.MaxDuration != 10*time.Minute || w.MaxStreams != 10000 {
		t.Fatalf("Watch = %+v, want 5s / 10m / 10000", w)
	}
}

func TestLoad_WatchVariablesAreRequired(t *testing.T) {
	for _, name := range []string{"ROUTER_WATCH_FALLBACK_INTERVAL", "ROUTER_WATCH_MAX_DURATION", "ROUTER_WATCH_MAX_STREAMS",
		"ROUTER_WATCH_SEND_TIMEOUT", "ROUTER_GRPC_KEEPALIVE_TIME", "ROUTER_GRPC_KEEPALIVE_TIMEOUT"} {
		t.Run(name, func(t *testing.T) {
			env := validEnv()
			delete(env, name)
			_, err := loadWith(t, env)
			if err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("без %s: err = %v, want отказ с именем переменной", name, err)
			}
		})
	}
}

// Резервная проверка чаще срока жизни потока: иначе за время потока она не успела бы сработать ни разу.
func TestLoad_WatchFallbackMustBeShorterThanMaxDuration(t *testing.T) {
	tests := []struct {
		name, fallback, maxDuration string
		wantErr                     bool
	}{
		{"5 с при 10 мин — допустимо", "5s", "10m", false},
		{"равны — отказ", "10m", "10m", true},
		{"резерв дольше потока — отказ", "11m", "10m", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadWith(t, withEnv(map[string]string{
				"ROUTER_WATCH_FALLBACK_INTERVAL": tt.fallback,
				"ROUTER_WATCH_MAX_DURATION":      tt.maxDuration,
			}))
			if !tt.wantErr {
				if err != nil {
					t.Fatalf("неожиданный отказ: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("ожидался отказ при старте")
			}
			if !strings.Contains(err.Error(), "ROUTER_WATCH_FALLBACK_INTERVAL") || !strings.Contains(err.Error(), "ROUTER_WATCH_MAX_DURATION") {
				t.Fatalf("текст ошибки должен называть обе переменные: %v", err)
			}
		})
	}
}

// Срок отправки в поток и проверка живости клиента: значения из окружения, положительные, и мёртвый клиент обнаруживается
// раньше, чем истекает срок жизни потока.
func TestLoad_WatchLivenessSettings(t *testing.T) {
	cfg, err := loadWith(t, validEnv())
	if err != nil {
		t.Fatalf("Load() ошибка: %v", err)
	}
	if cfg.Watch.SendTimeout != 5*time.Second || cfg.KeepaliveTime != 30*time.Second || cfg.KeepaliveTimeout != 10*time.Second {
		t.Fatalf("send %v, keepalive %v / %v; want 5s, 30s / 10s", cfg.Watch.SendTimeout, cfg.KeepaliveTime, cfg.KeepaliveTimeout)
	}
	bad := []struct{ name, value string }{
		{"ROUTER_WATCH_SEND_TIMEOUT", "0s"},
		{"ROUTER_WATCH_SEND_TIMEOUT", "fast"},
		{"ROUTER_WATCH_SEND_TIMEOUT", "10m"}, // не меньше срока жизни потока
		{"ROUTER_GRPC_KEEPALIVE_TIME", "0s"},
		{"ROUTER_GRPC_KEEPALIVE_TIME", "10m"}, // с таймаутом не укладывается в срок жизни потока
		{"ROUTER_GRPC_KEEPALIVE_TIMEOUT", "-1s"},
		{"ROUTER_GRPC_KEEPALIVE_TIMEOUT", "0s"},
		{"ROUTER_WATCH_SEND_TIMEOUT", ""},
		{"ROUTER_GRPC_KEEPALIVE_TIME", ""},
		{"ROUTER_GRPC_KEEPALIVE_TIMEOUT", ""},
		{"ROUTER_GRPC_KEEPALIVE_TIMEOUT", "soon"},
	}
	for _, b := range bad {
		t.Run(b.name+"="+b.value, func(t *testing.T) {
			_, err := loadWith(t, withEnv(map[string]string{b.name: b.value}))
			if err == nil || !strings.Contains(err.Error(), b.name) {
				t.Fatalf("%s=%s: err = %v, want отказ с именем переменной", b.name, b.value, err)
			}
		})
	}
}

// Порядок только по сумме: каждое значение меньше срока жизни потока, а вместе — нет.
func TestLoad_WatchKeepaliveSumMustBeShorterThanMaxDuration(t *testing.T) {
	_, err := loadWith(t, withEnv(map[string]string{
		"ROUTER_GRPC_KEEPALIVE_TIME":    "9m",
		"ROUTER_GRPC_KEEPALIVE_TIMEOUT": "2m",
	}))
	if err == nil || !strings.Contains(err.Error(), "ROUTER_GRPC_KEEPALIVE_TIME") || !strings.Contains(err.Error(), "ROUTER_WATCH_MAX_DURATION") {
		t.Fatalf("сумма 11m при сроке потока 10m: err = %v, want отказ с именами переменных", err)
	}
}
