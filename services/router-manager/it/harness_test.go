//go:build integration

// Стенд интеграционных тестов router-manager: PostgreSQL, Redis с Sentinel и Keycloak поднимаются один раз на пакет
// (TestMain). Сервер router-manager собирается в процессе на каждый тест (harness_instance_test.go), токены — у
// настоящего Keycloak (harness_auth_test.go). Пароли и секреты случайные, на каждый запуск; в коде их нет.
package it

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/itsupport"
)

// Образы — только из кеша Mac (AGENTS.md, research.md R12): не тянуть другие теги.
const (
	imgPostgres = "postgres:16-alpine"
	imgRedis    = "redis:8.6.7-alpine"
	imgKeycloak = "quay.io/keycloak/keycloak:26.0.8"

	dbName      = "iot_commands"
	dbSuperUser = "postgres"
	// Роль сервиса — не router_manager: имя в GRANT миграций подставляется (ADR-0026)
	dbUser      = "rm-it-role"
	redisMaster = "platform-redis"
	realmName   = "iot-platform"
	// Адрес мастера, который Sentinel сообщает клиенту (announce-hostnames): переводится на проброшенный порт.
	redisMasterAlias = "redis-master"
	// Realm Keycloak — из репозитория инфраструктуры стенда (те же файлы, что у стенда).
	realmFile = "../../../infrastructure/config/keycloak/iot-platform-realm.json"
)

// stack — общие контейнеры пакета и данные, которые нужны всем тестам.
type stack struct {
	ctx        context.Context
	pgHostPort string
	pgSuper    *pgxpool.Pool
	dbPass     string
	redisPass  string
	// redisMasterAddr — адрес мастера с хоста (host:port), sentinelAddr — адрес Sentinel с хоста.
	redisMasterAddr string
	sentinelAddr    string
	redisMasterCtr  testcontainers.Container
	docker          *client.Client
	kcBase          string
	kcAdminUser     string
	kcAdminPass     string
	kcCtr           testcontainers.Container
	// secrets — клиент realm → секрет (из окружения контейнера Keycloak и из теста).
	secrets map[string]string
	keyID   string
	key     []byte
}

var stk *stack

func TestMain(m *testing.M) {
	s, cleanup, err := startStack(context.Background())
	if err != nil {
		fmt.Fprintln(os.Stderr, "каркас интеграционных тестов:", err)
		os.Exit(1)
	}
	stk = s
	code := m.Run()
	cleanup()
	os.Exit(code)
}

// startStack поднимает контейнеры и готовит данные; cleanup убирает их (Ryuk убирает и при аварии).
func startStack(ctx context.Context) (*stack, func(), error) {
	s := &stack{ctx: ctx, kcAdminUser: "it-admin", keyID: "k1"}
	var err error
	s.dbPass = randToken(16)
	s.redisPass = randToken(16)
	s.kcAdminPass = randToken(16)
	s.key = make([]byte, 32)
	if _, err := rand.Read(s.key); err != nil {
		return nil, nil, err
	}
	s.secrets = map[string]string{
		"router-manager-consumer": randToken(16),
		"router-manager-reader":   randToken(16),
		"device-service-consumer": randToken(16),
		"device-service-reader":   randToken(16),
	}
	if s.docker, err = client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation()); err != nil {
		return nil, nil, fmt.Errorf("клиент Docker: %w", err)
	}

	var cleanups []func()
	cleanup := func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
		_ = s.docker.Close()
	}
	fail := func(err error) (*stack, func(), error) {
		cleanup()
		return nil, nil, err
	}

	// PostgreSQL: суперпользователь готовит роль и схему; сервис подключается ПОД router_manager (как в стенде).
	superPass := randToken(16)
	pg, err := postgres.Run(ctx, imgPostgres,
		postgres.WithDatabase(dbName),
		postgres.WithUsername(dbSuperUser),
		postgres.WithPassword(superPass),
	)
	if err != nil {
		return fail(fmt.Errorf("PostgreSQL: %w", err))
	}
	cleanups = append(cleanups, func() { _ = pg.Terminate(context.Background()) })
	s.pgHostPort, err = hostPort(ctx, pg, "5432/tcp")
	if err != nil {
		return fail(err)
	}
	superDSN := "postgres://" + dbSuperUser + ":" + superPass + "@" + s.pgHostPort + "/" + dbName + "?sslmode=disable"
	if s.pgSuper, err = pgxpool.New(ctx, superDSN); err != nil {
		return fail(fmt.Errorf("пул суперпользователя: %w", err))
	}
	cleanups = append(cleanups, s.pgSuper.Close)
	if err := waitPing(ctx, s.pgSuper); err != nil {
		return fail(fmt.Errorf("PostgreSQL не отвечает: %w", err))
	}
	if _, err := s.pgSuper.Exec(ctx, "CREATE ROLE \""+dbUser+"\" LOGIN PASSWORD '"+s.dbPass+"'"); err != nil {
		return fail(fmt.Errorf("роль сервиса: %w", err))
	}
	apply := func(ctx context.Context, sql string) error {
		_, err := s.pgSuper.Exec(ctx, sql)
		return err
	}
	if err := itsupport.ApplyMigrations(ctx, apply, dbUser); err != nil {
		return fail(fmt.Errorf("миграции: %w", err))
	}

	// Redis: мастер и Sentinel в одной сети контейнеров, как общий Redis платформы (ADR-0008).
	nw, err := network.New(ctx)
	if err != nil {
		return fail(fmt.Errorf("сеть: %w", err))
	}
	cleanups = append(cleanups, func() { _ = nw.Remove(context.Background()) })
	if err := s.startRedis(nw, &cleanups); err != nil {
		return fail(err)
	}

	// Keycloak: realm из репозитория; секреты клиентов подставляются из окружения контейнера (как на стенде).
	if err := s.startKeycloak(&cleanups); err != nil {
		return fail(err)
	}
	return s, cleanup, nil
}

// startRedis поднимает мастер и Sentinel с конфигурацией платформы (infrastructure/config/redis).
func (s *stack) startRedis(nw *testcontainers.DockerNetwork, cleanups *[]func()) error {
	ctx := s.ctx
	master, err := testcontainers.Run(ctx, imgRedis,
		testcontainers.WithExposedPorts("6379/tcp"),
		testcontainers.WithCmd("redis-server", "--requirepass", s.redisPass, "--masterauth", s.redisPass),
		network.WithNetwork([]string{redisMasterAlias}, nw),
		testcontainers.WithWaitStrategy(wait.ForListeningPort("6379/tcp").WithStartupTimeout(60*time.Second)),
	)
	if err != nil {
		return fmt.Errorf("redis-мастер: %w", err)
	}
	*cleanups = append(*cleanups, func() { _ = master.Terminate(context.Background()) })
	s.redisMasterCtr = master

	conf := strings.Join([]string{
		"port 26379",
		"sentinel resolve-hostnames yes",
		"sentinel announce-hostnames yes",
		fmt.Sprintf("sentinel monitor %s %s 6379 1", redisMaster, redisMasterAlias),
		fmt.Sprintf("sentinel auth-pass %s %s", redisMaster, s.redisPass),
		fmt.Sprintf("sentinel down-after-milliseconds %s 60000", redisMaster),
		"",
	}, "\n")
	sentinel, err := testcontainers.Run(ctx, imgRedis,
		testcontainers.WithExposedPorts("26379/tcp"),
		// Sentinel переписывает свой конфиг, файл из контейнера (root, 0644) нельзя править: копия в /tmp.
		testcontainers.WithFiles(testcontainers.ContainerFile{
			Reader:            strings.NewReader(conf),
			ContainerFilePath: "/tmp/sentinel.src",
			FileMode:          0o644,
		}),
		testcontainers.WithCmd("sh", "-c", "cp /tmp/sentinel.src /tmp/sentinel.conf && exec redis-server /tmp/sentinel.conf --sentinel"),
		network.WithNetwork([]string{"redis-sentinel"}, nw),
		testcontainers.WithWaitStrategy(wait.ForListeningPort("26379/tcp").WithStartupTimeout(60*time.Second)),
	)
	if err != nil {
		return fmt.Errorf("sentinel: %w", err)
	}
	*cleanups = append(*cleanups, func() { _ = sentinel.Terminate(context.Background()) })

	if s.redisMasterAddr, err = hostPort(ctx, master, "6379/tcp"); err != nil {
		return err
	}
	if s.sentinelAddr, err = hostPort(ctx, sentinel, "26379/tcp"); err != nil {
		return err
	}
	return nil
}

// startKeycloak поднимает Keycloak 26.0.8 с realm из репозитория. Старт под эмуляцией amd64 — до нескольких минут.
func (s *stack) startKeycloak(cleanups *[]func()) error {
	ctx := s.ctx
	realm, err := filepath.Abs(realmFile)
	if err != nil {
		return err
	}
	kc, err := testcontainers.Run(ctx, imgKeycloak,
		testcontainers.WithExposedPorts("8080/tcp"),
		testcontainers.WithEnv(map[string]string{
			"KC_BOOTSTRAP_ADMIN_USERNAME":    s.kcAdminUser,
			"KC_BOOTSTRAP_ADMIN_PASSWORD":    s.kcAdminPass,
			"KC_DB":                          "dev-file",
			"KC_HTTP_ENABLED":                "true",
			"KC_HOSTNAME_STRICT":             "false",
			"ROUTER_MANAGER_CONSUMER_SECRET": s.secrets["router-manager-consumer"],
			"ROUTER_MANAGER_READER_SECRET":   s.secrets["router-manager-reader"],
			"DEVICE_SERVICE_CONSUMER_SECRET": s.secrets["device-service-consumer"],
			"DEVICE_SERVICE_READER_SECRET":   s.secrets["device-service-reader"],
			"JAVA_OPTS_APPEND":               "-Xms256m -Xmx512m",
		}),
		testcontainers.WithCmd("start-dev", "--import-realm", "--http-port=8080", "--health-enabled=true"),
		// Права 0644 явно: копия файла с правами 600 даёт «Failed to run import» (как в device-service)
		testcontainers.WithFiles(testcontainers.ContainerFile{
			HostFilePath:      realm,
			ContainerFilePath: "/opt/keycloak/data/import/iot-platform-realm.json",
			FileMode:          0o644,
		}),
		// Срок ожидания — явно: WithWaitStrategy ограничивает его 60 с поверх WithStartupTimeout, а Keycloak на занятом
		// Docker стартует дольше (сборка Quarkus — до 45 с).
		testcontainers.WithWaitStrategyAndDeadline(5*time.Minute, wait.ForHTTP("/realms/"+realmName).WithPort("8080/tcp").
			WithStatusCodeMatcher(func(status int) bool { return status == 200 }).
			WithStartupTimeout(5*time.Minute)),
	)
	if err != nil {
		return fmt.Errorf("Keycloak: %w", err)
	}
	*cleanups = append(*cleanups, func() { _ = kc.Terminate(context.Background()) })
	s.kcCtr = kc
	addr, err := hostPort(ctx, kc, "8080/tcp")
	if err != nil {
		return err
	}
	s.kcBase = "http://" + addr
	return nil
}

// hostPort — адрес порта контейнера с хоста: host:port.
func hostPort(ctx context.Context, c testcontainers.Container, port string) (string, error) {
	host, err := c.Host(ctx)
	if err != nil {
		return "", err
	}
	mapped, err := c.MappedPort(ctx, port)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s:%s", host, mapped.Port()), nil
}

// waitPing ждёт, пока PostgreSQL начнёт отвечать (контейнер может быть готов раньше проброса порта).
func waitPing(ctx context.Context, pool *pgxpool.Pool) error {
	deadline := time.Now().Add(60 * time.Second)
	var err error
	for time.Now().Before(deadline) {
		pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err = pool.Ping(pctx)
		cancel()
		if err == nil {
			return nil
		}
		time.Sleep(200 * time.Millisecond)
	}
	return err
}

// randToken — случайная строка для паролей и секретов тестового стенда.
func randToken(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

// b64Key — ключ мастера в формате ROUTER_AUTH_KEYS (base64).
func b64Key(k []byte) string { return base64.StdEncoding.EncodeToString(k) }

// queryCounter — счётчик SQL-выражений сервиса (pgx QueryTracer, FR-026): T031 считает запросы к базе.
type queryCounter struct {
	n atomic.Int64
}

func (q *queryCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	// Фоновое чтение отметки режима PostgreSQL (ROUTER_AUTH_MODE_POLL) — не запрос опроса роутера: в счёт не входит.
	if !strings.Contains(data.SQL, "router_auth_replay_mode") {
		q.n.Add(1)
	}
	return ctx
}

func (q *queryCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// redisPause приостанавливает Redis-мастер (docker pause) до конца теста или до redisUnpause (FR-013, T031–T033).
func redisPause(t *testing.T) {
	t.Helper()
	id := stk.redisMasterCtr.GetContainerID()
	if _, err := stk.docker.ContainerPause(context.Background(), id, client.ContainerPauseOptions{}); err != nil {
		t.Fatalf("pause Redis: %v", err)
	}
	t.Cleanup(func() { redisUnpause(t) })
}

// redisUnpause снимает паузу Redis-мастера; повторный вызов безопасен (ошибку «уже не на паузе» не считаем).
func redisUnpause(t *testing.T) {
	t.Helper()
	id := stk.redisMasterCtr.GetContainerID()
	_, _ = stk.docker.ContainerUnpause(context.Background(), id, client.ContainerUnpauseOptions{})
}

// chainTracer передаёт события трассировки по порядку обоим трассировщикам (трассы otelpgx и счётчик).
type chainTracer struct {
	a, b pgx.QueryTracer
}

func (c chainTracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	ctx = c.a.TraceQueryStart(ctx, conn, data)
	return c.b.TraceQueryStart(ctx, conn, data)
}

func (c chainTracer) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryEndData) {
	c.a.TraceQueryEnd(ctx, conn, data)
	c.b.TraceQueryEnd(ctx, conn, data)
}
