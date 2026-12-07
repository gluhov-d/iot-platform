// Package config разбирает конфигурацию сервиса router-manager из окружения и проверяет ограничения старта.
// Значений по умолчанию нет: любая переменная обязательна, пустая — ошибка. Текст ошибок называет переменную,
// значения (в том числе секреты) не печатает.
package config

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config — все параметры сервиса (plan.md «Переменные окружения», переменные, которые читает сам router-manager).
type Config struct {
	GRPCPort       int
	MetricsPort    int
	GRPCReflection bool
	// PprofEnabled — ROUTER_PPROF_ENABLED: /debug/pprof/ на порту метрик (FR-027, только для нагрузочной проверки).
	PprofEnabled         bool
	MaxConcurrentStreams uint32
	// KeepaliveTime, KeepaliveTimeout — ROUTER_GRPC_KEEPALIVE_TIME и ROUTER_GRPC_KEEPALIVE_TIMEOUT: проверка живости клиента.
	KeepaliveTime, KeepaliveTimeout time.Duration
	ShutdownTimeout                 time.Duration
	// RequestTimeout — верхний срок обработки вызова; меньшее из него и срока клиента проходит до PostgreSQL и Redis.
	RequestTimeout time.Duration
	// CommandSentTimeout — срок ожидания ответа роутера после выдачи команды (проход зависших).
	CommandSentTimeout time.Duration

	DB            DB
	Redis         Redis
	NegCache      NegCache
	Stuck         Stuck
	Events        Events
	Auth          Auth
	Watch         Watch
	Keycloak      Keycloak
	Observability Observability
}

// DB — база iot_commands на общем PostgreSQL. URL без учётки: пользователь и пароль — отдельно.
type DB struct {
	URL            string
	User           string
	Password       string
	MaxConns       int
	ConnectTimeout time.Duration
}

// Redis — общий Redis платформы через Sentinel (ADR-0008, plan.md «Переменные окружения»).
type Redis struct {
	// SentinelNodes — адреса Sentinel host:port (REDIS_SENTINEL_NODES, через запятую).
	SentinelNodes []string
	// MasterName — имя основного узла в Sentinel (REDIS_SENTINEL_MASTER).
	MasterName string
	// Password — пароль узлов Redis (REDIS_PASSWORD); Sentinel платформы работает без пароля.
	Password string
	// Timeout — dial/read/write go-redis (ROUTER_REDIS_TIMEOUT).
	Timeout time.Duration
}

// NegCache — негативный кэш «команды нет» (ADR-0022).
type NegCache struct {
	Enabled bool
	TTL     time.Duration
	GenTTL  time.Duration
}

// Stuck — проход зависших команд.
type Stuck struct {
	ScanInterval time.Duration
	ScanBatch    int
}

// Events — публикация событий outbox в лог.
type Events struct {
	PublishInterval time.Duration
	PublishBatch    int
}

// Auth — подпись роутеров (ADR-0023). Keys: идентификатор мастер-ключа → байты ключа.
type Auth struct {
	Keys         map[string][]byte
	CurrentKeyID string
	MaxSkew      time.Duration
	ReplayTTL    time.Duration
	// ModePoll — интервал чтения общей отметки режима PostgreSQL (ROUTER_AUTH_MODE_POLL, FR-018, R27).
	ModePoll time.Duration
}

// Watch — потоковая выдача WatchCommands (ADR-0028, FR-027).
type Watch struct {
	// FallbackInterval — ROUTER_WATCH_FALLBACK_INTERVAL: проверка базы потоком без сигнала Pub/Sub.
	FallbackInterval time.Duration
	// MaxDuration — ROUTER_WATCH_MAX_DURATION: предельное время жизни потока, затем сервер завершает его статусом OK.
	MaxDuration time.Duration
	// MaxStreams — ROUTER_WATCH_MAX_STREAMS: предел открытых потоков на экземпляр.
	MaxStreams int
	// SendTimeout — ROUTER_WATCH_SEND_TIMEOUT: срок отправки одной команды в поток.
	SendTimeout time.Duration
}

// Keycloak — проверка сервисного токена администратора (как device-service).
type Keycloak struct {
	IssuerURI      string
	JWKSURI        string
	JWKReadTimeout time.Duration
	// JWKRefreshInterval — период обновления ключей подписи токенов (KEYCLOAK_JWK_REFRESH_INTERVAL).
	JWKRefreshInterval time.Duration
	ClockSkew          time.Duration
	Audience           string
}

// Observability — журнал, трассы и срок снимка статусов.
type Observability struct {
	OTLPEndpoint           string
	ServiceName            string
	LogLevel               string
	StatusSnapshotInterval time.Duration
}

// FromEnv читает конфигурацию из переменных процесса.
func FromEnv() (Config, error) {
	return Load(os.LookupEnv)
}

// Load разбирает конфигурацию через функцию чтения окружения (тесты не трогают os.Environ).
func Load(lookup func(key string) (string, bool)) (Config, error) {
	r := &reader{lookup: lookup}
	var c Config

	c.GRPCPort = r.port("ROUTER_MANAGER_GRPC_PORT")
	c.MetricsPort = r.port("ROUTER_MANAGER_METRICS_PORT")
	c.PprofEnabled = r.boolean("ROUTER_PPROF_ENABLED")
	c.GRPCReflection = r.boolean("ROUTER_GRPC_REFLECTION")
	c.MaxConcurrentStreams = uint32(r.integer("ROUTER_MAX_CONCURRENT_STREAMS"))
	c.KeepaliveTime = r.duration("ROUTER_GRPC_KEEPALIVE_TIME")
	c.KeepaliveTimeout = r.duration("ROUTER_GRPC_KEEPALIVE_TIMEOUT")
	c.ShutdownTimeout = r.duration("ROUTER_SHUTDOWN_TIMEOUT")
	c.RequestTimeout = r.duration("ROUTER_REQUEST_TIMEOUT")
	c.CommandSentTimeout = r.duration("ROUTER_COMMAND_SENT_TIMEOUT")

	c.DB = DB{
		URL:            r.str("ROUTER_MANAGER_DB_URL"),
		User:           r.str("ROUTER_MANAGER_DB_USER"),
		Password:       r.str("ROUTER_MANAGER_DB_PASSWORD"),
		MaxConns:       r.integer("ROUTER_DB_MAX_CONNS"),
		ConnectTimeout: r.duration("ROUTER_DB_CONNECT_TIMEOUT"),
	}
	c.Redis = Redis{
		SentinelNodes: r.list("REDIS_SENTINEL_NODES"),
		MasterName:    r.str("REDIS_SENTINEL_MASTER"),
		Password:      r.str("REDIS_PASSWORD"),
		Timeout:       r.duration("ROUTER_REDIS_TIMEOUT"),
	}
	c.NegCache = NegCache{
		Enabled: r.boolean("ROUTER_NEG_CACHE_ENABLED"),
		TTL:     r.duration("ROUTER_NEG_CACHE_TTL"),
		GenTTL:  r.duration("ROUTER_GEN_TTL"),
	}
	c.Stuck = Stuck{
		ScanInterval: r.duration("ROUTER_STUCK_SCAN_INTERVAL"),
		ScanBatch:    r.integer("ROUTER_STUCK_SCAN_BATCH"),
	}
	c.Events = Events{
		PublishInterval: r.duration("ROUTER_EVENT_PUBLISH_INTERVAL"),
		PublishBatch:    r.integer("ROUTER_EVENT_PUBLISH_BATCH"),
	}

	keysRaw := r.str("ROUTER_AUTH_KEYS")
	c.Auth = Auth{
		CurrentKeyID: r.str("ROUTER_AUTH_CURRENT_KEY_ID"),
		MaxSkew:      r.duration("ROUTER_AUTH_MAX_SKEW"),
		ReplayTTL:    r.duration("ROUTER_AUTH_REPLAY_TTL"),
		ModePoll:     r.duration("ROUTER_AUTH_MODE_POLL"),
	}
	c.Watch = Watch{
		FallbackInterval: r.duration("ROUTER_WATCH_FALLBACK_INTERVAL"),
		MaxDuration:      r.duration("ROUTER_WATCH_MAX_DURATION"),
		MaxStreams:       r.integer("ROUTER_WATCH_MAX_STREAMS"),
		SendTimeout:      r.duration("ROUTER_WATCH_SEND_TIMEOUT"),
	}
	c.Keycloak = Keycloak{
		IssuerURI:          r.absURL("KEYCLOAK_ISSUER_URI"),
		JWKSURI:            r.absURL("KEYCLOAK_JWK_SET_URI"),
		JWKReadTimeout:     r.duration("KEYCLOAK_JWK_READ_TIMEOUT"),
		JWKRefreshInterval: r.duration("KEYCLOAK_JWK_REFRESH_INTERVAL"),
		ClockSkew:          r.duration("JWT_CLOCK_SKEW"),
		Audience:           r.str("ROUTER_MANAGER_AUDIENCE"),
	}
	c.Observability = Observability{
		OTLPEndpoint:           r.str("OTEL_EXPORTER_OTLP_ENDPOINT"),
		ServiceName:            r.str("OTEL_SERVICE_NAME"),
		LogLevel:               r.logLevel("LOG_LEVEL"),
		StatusSnapshotInterval: r.duration("ROUTER_STATUS_SNAPSHOT_INTERVAL"),
	}
	if r.err != nil {
		return Config{}, r.err
	}

	if c.DB.URL != "" {
		if err := checkDBURL("ROUTER_MANAGER_DB_URL", c.DB.URL); err != nil {
			return Config{}, err
		}
	}
	keys, err := parseKeys("ROUTER_AUTH_KEYS", keysRaw)
	if err != nil {
		return Config{}, err
	}
	c.Auth.Keys = keys
	if _, ok := keys[c.Auth.CurrentKeyID]; !ok {
		return Config{}, errors.New("config: ROUTER_AUTH_CURRENT_KEY_ID не совпадает ни с одним идентификатором из ROUTER_AUTH_KEYS")
	}
	if c.Auth.ReplayTTL < 2*c.Auth.MaxSkew {
		return Config{}, errors.New("config: ROUTER_AUTH_REPLAY_TTL должен быть не меньше 2 × ROUTER_AUTH_MAX_SKEW")
	}
	// Пауза первого запроса при сбое Redis (1,5 × интервал) должна укладываться в половину срока запроса (ADR-0023).
	if c.Auth.ModePoll*3/2 >= c.RequestTimeout/2 {
		return Config{}, errors.New("config: ROUTER_AUTH_MODE_POLL × 1,5 должен быть меньше половины ROUTER_REQUEST_TIMEOUT")
	}
	// Резервная проверка срабатывает чаще, чем живёт поток: иначе за время потока она не успела бы ни разу.
	if c.Watch.FallbackInterval >= c.Watch.MaxDuration {
		return Config{}, errors.New("config: ROUTER_WATCH_FALLBACK_INTERVAL должен быть меньше ROUTER_WATCH_MAX_DURATION")
	}
	// Клиент, который не читает поток или умер без закрытия соединения, обнаруживается раньше, чем истекает срок жизни потока.
	if c.Watch.SendTimeout >= c.Watch.MaxDuration {
		return Config{}, errors.New("config: ROUTER_WATCH_SEND_TIMEOUT должен быть меньше ROUTER_WATCH_MAX_DURATION")
	}
	if c.KeepaliveTime+c.KeepaliveTimeout >= c.Watch.MaxDuration {
		return Config{}, errors.New("config: ROUTER_GRPC_KEEPALIVE_TIME + ROUTER_GRPC_KEEPALIVE_TIMEOUT должны быть меньше ROUTER_WATCH_MAX_DURATION")
	}
	if c.NegCache.TTL+c.RequestTimeout >= 20*time.Second {
		return Config{}, errors.New("config: ROUTER_NEG_CACHE_TTL + ROUTER_REQUEST_TIMEOUT должны быть меньше 20 с")
	}
	return c, nil
}

// reader копит первую ошибку: после неё все чтения возвращают нулевые значения.
type reader struct {
	lookup func(string) (string, bool)
	err    error
}

func (r *reader) raw(name string) string {
	if r.err != nil {
		return ""
	}
	v, ok := r.lookup(name)
	if !ok || v == "" {
		r.fail(name, "не задана")
		return ""
	}
	return v
}

func (r *reader) fail(name, reason string) {
	if r.err == nil {
		r.err = fmt.Errorf("config: переменная %s: %s", name, reason)
	}
}

func (r *reader) str(name string) string {
	return r.raw(name)
}

func (r *reader) absURL(name string) string {
	v := r.raw(name)
	if v == "" {
		return ""
	}
	u, err := url.Parse(v)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		r.fail(name, "нужен абсолютный адрес http или https")
		return ""
	}
	return v
}

func (r *reader) duration(name string) time.Duration {
	v := r.raw(name)
	if v == "" {
		return 0
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		r.fail(name, "нужна положительная длительность, например 2s или 100ms")
		return 0
	}
	return d
}

// list — элементы через запятую; пробелы вокруг обрезаются, пустой элемент — ошибка.
func (r *reader) list(name string) []string {
	v := r.raw(name)
	if v == "" {
		return nil
	}
	var out []string
	for _, item := range strings.Split(v, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			r.fail(name, "нужен список через запятую без пустых элементов, например host:port,host:port")
			return nil
		}
		out = append(out, item)
	}
	return out
}

func (r *reader) integer(name string) int {
	v := r.raw(name)
	if v == "" {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		r.fail(name, "нужно целое число не меньше 1")
		return 0
	}
	return n
}

func (r *reader) port(name string) int {
	v := r.raw(name)
	if v == "" {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 || n > 65535 {
		r.fail(name, "нужен номер порта 1–65535")
		return 0
	}
	return n
}

func (r *reader) boolean(name string) bool {
	switch r.raw(name) {
	case "true":
		return true
	case "false":
		return false
	case "":
		return false
	default:
		r.fail(name, "нужно true или false")
		return false
	}
}

func (r *reader) logLevel(name string) string {
	v := r.raw(name)
	switch v {
	case "DEBUG", "INFO", "WARN", "ERROR":
		return v
	case "":
		return ""
	default:
		r.fail(name, "нужен один из уровней DEBUG, INFO, WARN, ERROR")
		return ""
	}
}

// checkDBURL: адрес базы без учётки и без других схем; учётка — ROUTER_MANAGER_DB_USER / _PASSWORD.
func checkDBURL(name, raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Host == "" {
		return fmt.Errorf("config: переменная %s: нужен адрес postgres://хост:порт/база", name)
	}
	if u.User != nil {
		return fmt.Errorf("config: переменная %s: учётка задаётся отдельными переменными, не в адресе", name)
	}
	return nil
}

// parseKeys разбирает ROUTER_AUTH_KEYS: id:base64[,id:base64]; ошибка не печатает значение.
func parseKeys(name, raw string) (map[string][]byte, error) {
	keys := map[string][]byte{}
	for _, item := range strings.Split(raw, ",") {
		id, enc, ok := strings.Cut(item, ":")
		if !ok || id == "" || enc == "" {
			return nil, fmt.Errorf("config: переменная %s: формат id:base64[,id:base64]", name)
		}
		if _, dup := keys[id]; dup {
			return nil, fmt.Errorf("config: переменная %s: идентификатор ключа повторяется", name)
		}
		key, err := base64.StdEncoding.DecodeString(enc)
		if err != nil || len(key) == 0 {
			return nil, fmt.Errorf("config: переменная %s: ключ должен быть непустой строкой base64", name)
		}
		keys[id] = key
	}
	return keys, nil
}
