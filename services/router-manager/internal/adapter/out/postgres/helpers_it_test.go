//go:build integration

package postgres

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/config"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/itsupport"
)

// Общие средства интеграционных тестов: PostgreSQL 16 из кеша образов, миграции db-migrator, роль сервиса с нестандартным именем.
// Пароли — тестовые константы контейнера, не настоящие секреты.
const (
	pgImage   = "postgres:16-alpine"
	dbName    = "iot_commands"
	superUser = "postgres"
	superPass = "postgres-it"
	// Роль сервиса — НЕ router_manager: имя в GRANT миграций подставляется, литерала в схеме нет (ADR-0026)
	svcUser = "rm-it-role"
	svcPass = "router-manager-it"
)

// pgEnv — запущенный PostgreSQL и пул суперпользователя для подготовки и проверок.
type pgEnv struct {
	ctr      *tcpostgres.PostgresContainer
	hostPort string // host:port без учётки
	super    *pgxpool.Pool
}

// startPG поднимает свой контейнер (его убирает Cleanup) и накатывает схему V1 под суперпользователем.
func startPG(t *testing.T) *pgEnv {
	t.Helper()
	ctx := context.Background()
	ctr, err := tcpostgres.Run(ctx, pgImage,
		tcpostgres.WithDatabase(dbName),
		tcpostgres.WithUsername(superUser),
		tcpostgres.WithPassword(superPass),
	)
	if err != nil {
		t.Fatalf("запуск PostgreSQL: %v", err)
	}
	t.Cleanup(func() { _ = ctr.Terminate(context.Background()) })

	host, err := ctr.Host(ctx)
	if err != nil {
		t.Fatalf("адрес контейнера: %v", err)
	}
	port, err := ctr.MappedPort(ctx, "5432/tcp")
	if err != nil {
		t.Fatalf("порт контейнера: %v", err)
	}
	env := &pgEnv{ctr: ctr, hostPort: net.JoinHostPort(host, port.Port())}

	super, err := pgxpool.New(ctx, "postgres://"+superUser+":"+superPass+"@"+env.hostPort+"/"+dbName+"?sslmode=disable")
	if err != nil {
		t.Fatalf("пул суперпользователя: %v", err)
	}
	t.Cleanup(super.Close)
	env.super = super
	// Готовность: контейнер помечен готовым раньше, чем проброс порта начинает отвечать стабильно.
	waitReady(t, super)

	// Роль создаётся до миграции (research.md R22), схема — V1 из db-migrator.
	if _, err := super.Exec(ctx, "CREATE ROLE \""+svcUser+"\" LOGIN PASSWORD '"+svcPass+"'"); err != nil {
		t.Fatalf("роль сервиса: %v", err)
	}
	apply := func(ctx context.Context, sql string) error {
		_, err := super.Exec(ctx, sql)
		return err
	}
	if err := itsupport.ApplyMigrations(ctx, apply, svcUser); err != nil {
		t.Fatalf("миграции: %v", err)
	}
	return env
}

// servicePool открывает пул адаптера под ролью router_manager (тем же конструктором, что и в сервисе).
func (e *pgEnv) servicePool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := NewPool(context.Background(), config.DB{
		URL:            "postgres://" + e.hostPort + "/" + dbName + "?sslmode=disable",
		User:           svcUser,
		Password:       svcPass,
		MaxConns:       16,
		ConnectTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("пул сервиса: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// count — число строк по запросу под суперпользователем (проверки состояния).
func (e *pgEnv) count(t *testing.T, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := e.super.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("счёт строк %q: %v", query, err)
	}
	return n
}

func routerID(i int) string { return fmt.Sprintf("r-%02d", i) }

// newPending — новая команда в статусе NEW с UUIDv7, как её строит домен.
func newPending(t *testing.T, router, req string) model.Command {
	t.Helper()
	id, err := uuid.NewV7()
	if err != nil {
		t.Fatalf("UUIDv7: %v", err)
	}
	return model.Command{
		ID:        id.String(),
		RouterID:  router,
		Type:      model.TypeReboot,
		Params:    map[string]string{},
		RequestID: req,
		Status:    model.StatusNew,
		CreatedBy: "it-client",
	}
}

// idCounter — число выдач/подтверждений по идентификатору (потокобезопасно).
type idCounter struct {
	mu sync.Mutex
	m  map[string]int
}

func newIDCounter() *idCounter { return &idCounter{m: map[string]int{}} }

func (c *idCounter) add(id string) {
	c.mu.Lock()
	c.m[id]++
	c.mu.Unlock()
}

// check проверяет: всего n идентификаторов, каждый ровно один раз.
func (c *idCounter) check(t *testing.T, what string, n int) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	total, maxN := 0, 0
	for _, v := range c.m {
		total += v
		maxN = max(maxN, v)
	}
	if len(c.m) != n || total != n || maxN != 1 {
		t.Fatalf("%s: уникальных %d, всего %d, максимум %d; want %d по одному", what, len(c.m), total, maxN, n)
	}
}

// deadlineFor — общий предел ожидания конкурентных прогонов: тест не висит дольше минуты с лишним.
func deadlineFor() time.Time { return time.Now().Add(90 * time.Second) }

// waitReady ждёт, пока PostgreSQL стабильно отвечает на Ping (до 30 с): первые подключения через проброс порта
// могут рваться, пока сервер не принял их без ошибок.
func waitReady(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var last error
	for {
		if last = pool.Ping(ctx); last == nil {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("PostgreSQL не отвечает: %v", last)
		case <-time.After(500 * time.Millisecond):
		}
	}
}
