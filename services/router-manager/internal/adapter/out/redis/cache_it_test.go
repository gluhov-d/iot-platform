//go:build integration

package redis

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/client"
	goredis "github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/config"
)

// Образ и пароль — только для тестового Redis; секрет тестовый, в стенде не используется.
const (
	itRedisImage  = "redis:8.6.7-alpine"
	itRedisPass   = "it-redis-pw-5d1c"
	itMasterName  = "platform-redis"
	itMasterAlias = "redis-master"
	itRouterID    = "router-it-1"
	// Срок вызова из сценария R7: 300 мс; сверх 400 мс — отказ.
	itCallDeadline = 300 * time.Millisecond
	itCallBudget   = 400 * time.Millisecond
)

// platform — Redis-мастер и Sentinel в одной сети testcontainers, как общий Redis платформы (ADR-0008).
type platform struct {
	t          *testing.T
	master     testcontainers.Container
	sentinel   testcontainers.Container
	sentinelAd string // адрес Sentinel с хоста: host:port
	masterAd   string // адрес мастера с хоста: host:port
	dockerCli  *client.Client
}

// startPlatform поднимает мастер и один Sentinel. Sentinel знает мастер по имени сети; адрес мастера
// из Sentinel — имя (announce-hostnames), тестовый клиент переводит его на проброшенный порт (dialer).
func startPlatform(t *testing.T) *platform {
	t.Helper()
	ctx := context.Background()

	nw, err := network.New(ctx)
	if err != nil {
		t.Fatalf("сеть: %v", err)
	}
	t.Cleanup(func() { _ = nw.Remove(context.Background()) })

	master, err := testcontainers.Run(ctx, itRedisImage,
		testcontainers.WithExposedPorts("6379/tcp"),
		testcontainers.WithCmd("redis-server", "--requirepass", itRedisPass, "--masterauth", itRedisPass),
		network.WithNetwork([]string{itMasterAlias}, nw),
		testcontainers.WithWaitStrategy(wait.ForListeningPort("6379/tcp").WithStartupTimeout(60*time.Second)),
	)
	if err != nil {
		t.Fatalf("redis-мастер: %v", err)
	}
	t.Cleanup(func() { _ = master.Terminate(context.Background()) })

	// Конфигурация Sentinel — как у платформы (infrastructure/config/redis), в одну строку через printf.
	script := strings.Join([]string{
		`printf '%s\n'`,
		`"port 26379"`,
		`"sentinel resolve-hostnames yes"`,
		`"sentinel announce-hostnames yes"`,
		fmt.Sprintf(`"sentinel monitor %s %s 6379 1"`, itMasterName, itMasterAlias),
		fmt.Sprintf(`"sentinel auth-pass %s %s"`, itMasterName, itRedisPass),
		fmt.Sprintf(`"sentinel down-after-milliseconds %s 60000"`, itMasterName),
		`> /tmp/s.conf && exec redis-server /tmp/s.conf --sentinel`,
	}, " ")
	sentinel, err := testcontainers.Run(ctx, itRedisImage,
		testcontainers.WithExposedPorts("26379/tcp"),
		testcontainers.WithCmd("sh", "-c", script),
		network.WithNetwork([]string{"redis-sentinel"}, nw),
		testcontainers.WithWaitStrategy(wait.ForListeningPort("26379/tcp").WithStartupTimeout(60*time.Second)),
	)
	if err != nil {
		t.Fatalf("sentinel: %v", err)
	}
	t.Cleanup(func() { _ = sentinel.Terminate(context.Background()) })

	p := &platform{t: t, master: master, sentinel: sentinel}
	if p.masterAd, err = hostPort(ctx, master, "6379/tcp"); err != nil {
		t.Fatalf("адрес мастера: %v", err)
	}
	if p.sentinelAd, err = hostPort(ctx, sentinel, "26379/tcp"); err != nil {
		t.Fatalf("адрес sentinel: %v", err)
	}
	if p.dockerCli, err = client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation()); err != nil {
		t.Fatalf("клиент Docker: %v", err)
	}
	t.Cleanup(func() { _ = p.dockerCli.Close() })
	return p
}

// hostPort — адрес порта контейнера с хоста в виде host:port (Endpoint отдаёт схему с портом, не годится для Dial).
func hostPort(ctx context.Context, c testcontainers.Container, port string) (string, error) {
	host, err := c.Host(ctx)
	if err != nil {
		return "", err
	}
	mapped, err := c.MappedPort(ctx, port)
	if err != nil {
		return "", err
	}
	return net.JoinHostPort(host, mapped.Port()), nil
}

// dialer переводит адрес мастера из Sentinel (имя в сети) на проброшенный порт хоста.
func (p *platform) dialer() func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr == itMasterAlias+":6379" {
			addr = p.masterAd
		}
		var d net.Dialer
		return d.DialContext(ctx, network, addr)
	}
}

// productionClient — клиент из конфигурации сервиса (ROUTER_REDIS_TIMEOUT = 100 мс).
func (p *platform) productionClient(t *testing.T) *goredis.Client {
	t.Helper()
	c, err := NewFailoverClient(config.Redis{
		SentinelNodes: []string{p.sentinelAd},
		MasterName:    itMasterName,
		Password:      itRedisPass,
		Timeout:       100 * time.Millisecond,
	}, p.dialer())
	if err != nil {
		t.Fatalf("клиент: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// pause приостанавливает мастер (docker pause) и снимает паузу при завершении теста.
func (p *platform) pause(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	id := p.master.GetContainerID()
	if _, err := p.dockerCli.ContainerPause(ctx, id, client.ContainerPauseOptions{}); err != nil {
		t.Fatalf("pause: %v", err)
	}
	t.Cleanup(func() {
		_, _ = p.dockerCli.ContainerUnpause(context.Background(), id, client.ContainerUnpauseOptions{})
	})
}

func (p *platform) unpause(t *testing.T) {
	t.Helper()
	if _, err := p.dockerCli.ContainerUnpause(context.Background(), p.master.GetContainerID(), client.ContainerUnpauseOptions{}); err != nil {
		t.Fatalf("unpause: %v", err)
	}
}

// warm — первое обращение заранее: клиент узнаёт мастер через Sentinel до паузы.
func warm(t *testing.T, c *goredis.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Ping(ctx).Err(); err != nil {
		t.Fatalf("прогрев: %v", err)
	}
}

// TestSentinelFindsMasterByName — клиент по имени мастера через Sentinel попадает на основной узел (R8).
func TestSentinelFindsMasterByName(t *testing.T) {
	p := startPlatform(t)
	c := p.productionClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	role, err := c.Do(ctx, "ROLE").Slice()
	if err != nil {
		t.Fatalf("ROLE: %v", err)
	}
	if len(role) == 0 || role[0] != "master" {
		t.Fatalf("роль узла = %v, ожидался master", role)
	}
}

// TestRedisDeadline_ContextFlagReturnsWithinBudget — при паузе Redis вызов с контекстом 300 мс возвращается
// не позже 400 мс при ContextTimeoutEnabled; без флага клиент ждёт собственный тайм-аут (R7).
func TestRedisDeadline_ContextFlagReturnsWithinBudget(t *testing.T) {
	tests := []struct {
		name        string
		flag        bool
		wantWithin  bool
		readTimeout time.Duration
	}{
		{"с флагом — срок контекста соблюдается", true, true, 5 * time.Second},
		{"без флага — ждёт собственный тайм-аут 5 с", false, false, 5 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := startPlatform(t)
			c := goredis.NewFailoverClient(&goredis.FailoverOptions{
				MasterName:            itMasterName,
				SentinelAddrs:         []string{p.sentinelAd},
				Password:              itRedisPass,
				Dialer:                p.dialer(),
				DialTimeout:           tt.readTimeout,
				ReadTimeout:           tt.readTimeout,
				WriteTimeout:          tt.readTimeout,
				ContextTimeoutEnabled: tt.flag,
				MaxRetries:            0,
			})
			t.Cleanup(func() { _ = c.Close() })
			warm(t, c)

			p.pause(t)
			ctx, cancel := context.WithTimeout(context.Background(), itCallDeadline)
			defer cancel()
			t0 := time.Now()
			err := c.Ping(ctx).Err()
			elapsed := time.Since(t0)
			t.Logf("флаг=%v: ошибка=%v, за %v", tt.flag, err, elapsed.Round(time.Millisecond))

			if err == nil {
				t.Fatal("при паузе ожидалась ошибка")
			}
			within := elapsed <= itCallBudget
			if within != tt.wantWithin {
				t.Fatalf("за %v (порог %v): вернулся в срок = %v, ожидалось %v", elapsed, itCallBudget, within, tt.wantWithin)
			}
		})
	}
}

// TestCacheGeneration_CreateBetweenReadAndMarkLeavesNoEmpty — гонка поколения (R5): опрос прочитал поколение,
// создание сделало INCR+DEL, запись «нет команды» со старым поколением не появляется; со свежим — появляется.
func TestCacheGeneration_CreateBetweenReadAndMarkLeavesNoEmpty(t *testing.T) {
	p := startPlatform(t)
	c := p.productionClient(t)
	cache := NewCache(c)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const ttl = 15 * time.Second
	const genTTL = time.Hour

	gen, err := cache.Generation(ctx, itRouterID)
	if err != nil || gen != "" {
		t.Fatalf("начальное поколение = %q, %v; ожидалось пустое", gen, err)
	}
	// Опрос читает базу (нет команды), затем создание фиксирует команду и сбрасывает запись.
	if err := cache.BumpGeneration(ctx, itRouterID, genTTL); err != nil {
		t.Fatalf("создание: %v", err)
	}
	marked, err := cache.MarkEmptyIfGeneration(ctx, itRouterID, gen, ttl)
	if err != nil || marked {
		t.Fatalf("запись со старым поколением: записано=%v, ошибка=%v; ожидалось не записано", marked, err)
	}
	if has, _ := cache.HasEmpty(ctx, itRouterID); has {
		t.Fatal("после гонки запись «нет команды» появилась")
	}

	fresh, err := cache.Generation(ctx, itRouterID)
	if err != nil || fresh != "1" {
		t.Fatalf("поколение после создания = %q, %v; ожидалось 1", fresh, err)
	}
	marked, err = cache.MarkEmptyIfGeneration(ctx, itRouterID, fresh, ttl)
	if err != nil || !marked {
		t.Fatalf("запись со свежим поколением: записано=%v, ошибка=%v; ожидалось записано", marked, err)
	}
	if has, _ := cache.HasEmpty(ctx, itRouterID); !has {
		t.Fatal("запись «нет команды» со свежим поколением не появилась")
	}
	pttl, err := c.Do(ctx, "PTTL", "router:cmd:none:v1:"+itRouterID).Int64()
	if err != nil || pttl <= 0 || pttl > ttl.Milliseconds() {
		t.Fatalf("срок записи = %d мс, %v; ожидалось (0, %d]", pttl, err, ttl.Milliseconds())
	}
	genPTTL, err := c.Do(ctx, "PTTL", "router:cmd:gen:v1:"+itRouterID).Int64()
	if err != nil || genPTTL <= 0 || genPTTL > genTTL.Milliseconds() {
		t.Fatalf("срок поколения = %d мс, %v; ожидалось (0, %d]", genPTTL, err, genTTL.Milliseconds())
	}
}

// TestCachePauseAndRecovery — при паузе методы кэша и SET NX подписи возвращают ошибку за срок вызова (R6);
// после unpause работают тем же клиентом, без пересоздания.
func TestCachePauseAndRecovery(t *testing.T) {
	p := startPlatform(t)
	c := p.productionClient(t)
	cache := NewCache(c)
	replay := NewReplay(c)
	warm(t, c)

	p.pause(t)
	ops := map[string]func(ctx context.Context) error{
		"Generation": func(ctx context.Context) error {
			_, err := cache.Generation(ctx, itRouterID)
			return err
		},
		"HasEmpty": func(ctx context.Context) error {
			_, err := cache.HasEmpty(ctx, itRouterID)
			return err
		},
		"MarkEmptyIfGeneration": func(ctx context.Context) error {
			_, err := cache.MarkEmptyIfGeneration(ctx, itRouterID, "", 15*time.Second)
			return err
		},
		"BumpGeneration": func(ctx context.Context) error {
			return cache.BumpGeneration(ctx, itRouterID, time.Hour)
		},
		"Remember (SET NX подписи)": func(ctx context.Context) error {
			_, err := replay.Remember(ctx, itRouterID, "c2ln", 120*time.Second)
			return err
		},
	}
	for name, op := range ops {
		ctx, cancel := context.WithTimeout(context.Background(), itCallDeadline)
		t0 := time.Now()
		err := op(ctx)
		elapsed := time.Since(t0)
		cancel()
		if err == nil {
			t.Errorf("%s при паузе: ошибка не возвращена", name)
		}
		if elapsed > itCallBudget {
			t.Errorf("%s при паузе: вернулся за %v, порог %v", name, elapsed, itCallBudget)
		}
		if errors.Is(err, goredis.Nil) {
			t.Errorf("%s при паузе: redis.Nil вместо ошибки связи", name)
		}
	}

	p.unpause(t)
	// Восстановление: тем же клиентом. Первый вызов может уложиться в срок переподключения, поэтому повтор.
	var err error
	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err = cache.Generation(ctx, itRouterID)
		cancel()
		if err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("после unpause кэш не работает тем же клиентом: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	// Другая подпись: команда, отправленная во время паузы, остаётся в буфере соединения и может выполниться
	// после unpause, хотя клиент уже вернул ошибку по сроку, — тогда прежняя подпись окажется записанной.
	first, err := replay.Remember(ctx, itRouterID, "c2lnLWFmdGVy", 120*time.Second)
	if err != nil || !first {
		t.Fatalf("после unpause SET NX: записан впервые=%v, ошибка=%v", first, err)
	}
}

// TestReplayRemember_SetNXRecordsOnceWithTTL — SET NX подписи: первый раз true, повтор false, срок ≤ ttl (R23).
func TestReplayRemember_SetNXRecordsOnceWithTTL(t *testing.T) {
	p := startPlatform(t)
	c := p.productionClient(t)
	replay := NewReplay(c)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const ttl = 120 * time.Second

	first, err := replay.Remember(ctx, itRouterID, "c2lnbmF0dXJl", ttl)
	if err != nil || !first {
		t.Fatalf("первый раз: записан=%v, ошибка=%v", first, err)
	}
	again, err := replay.Remember(ctx, itRouterID, "c2lnbmF0dXJl", ttl)
	if err != nil || again {
		t.Fatalf("повтор: записан=%v, ошибка=%v; ожидалось false без ошибки", again, err)
	}
	pttl, err := c.Do(ctx, "PTTL", "router:sig:v1:"+itRouterID+":c2lnbmF0dXJl").Int64()
	if err != nil || pttl <= 0 || pttl > ttl.Milliseconds() {
		t.Fatalf("срок ключа подписи = %d мс, %v; ожидалось (0, %d]", pttl, err, ttl.Milliseconds())
	}
}
