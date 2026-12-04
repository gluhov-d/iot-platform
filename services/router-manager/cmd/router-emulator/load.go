package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/gluhov-d/iot-platform/services/router-manager/emulator"
	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
)

// loadConf — параметры нагрузочного прогона (FR-027): длительность и адреса /metrics экземпляров router-manager.
type loadConf struct {
	duration   time.Duration
	scrapeURLs []string
}

// loadLoadConf читает EMULATOR_LOAD_DURATION (обязательна) и EMULATOR_LOAD_SCRAPE_URLS (необязательна: без неё доля ответов
// из кэша в сводке не считается). Значений по умолчанию нет.
func loadLoadConf(lookup lookupFunc) (loadConf, error) {
	var lc loadConf
	raw, err := required(lookup, "EMULATOR_LOAD_DURATION")
	if err != nil {
		return lc, err
	}
	if lc.duration, err = time.ParseDuration(raw); err != nil || lc.duration <= 0 {
		return lc, errors.New("переменная EMULATOR_LOAD_DURATION: нужна положительная длительность, например 60s")
	}
	if v, ok := lookup("EMULATOR_LOAD_SCRAPE_URLS"); ok && strings.TrimSpace(v) != "" {
		for _, u := range strings.Split(v, ",") {
			u = strings.TrimSpace(u)
			if !strings.HasPrefix(u, "http://") && !strings.HasPrefix(u, "https://") {
				return lc, errors.New("переменная EMULATOR_LOAD_SCRAPE_URLS: адреса http(s)://host:port/metrics через запятую")
			}
			lc.scrapeURLs = append(lc.scrapeURLs, u)
		}
	}
	return lc, nil
}

// scrapeSources складывает router_manager_polls_total по источнику у всех экземпляров.
func scrapeSources(ctx context.Context, urls []string) (emulator.SourceCounts, error) {
	var sum emulator.SourceCounts
	client := &http.Client{Timeout: 5 * time.Second}
	for _, u := range urls {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return sum, fmt.Errorf("метрики %s: %w", u, err)
		}
		resp, err := client.Do(req)
		if err != nil {
			return sum, fmt.Errorf("метрики %s: %w", u, err)
		}
		cache, db, perr := func() (float64, float64, error) {
			defer func() { _, _ = io.Copy(io.Discard, resp.Body); _ = resp.Body.Close() }()
			if resp.StatusCode != http.StatusOK {
				return 0, 0, fmt.Errorf("ответ %d", resp.StatusCode)
			}
			return emulator.PollSources(resp.Body)
		}()
		if perr != nil {
			return sum, fmt.Errorf("метрики %s: %w", u, perr)
		}
		sum.Cache += cache
		sum.DB += db
	}
	return sum, nil
}

// runLoad — подкоманда load: флот работает EMULATOR_LOAD_DURATION, затем печатается сводка и программа завершается.
// Снимки метрик сервиса до и после дают долю ответов из кэша.
func runLoad(logger *slog.Logger, out io.Writer) error {
	set, rc, err := loadSettings(os.LookupEnv, time.Now().UnixNano())
	if err != nil {
		return err
	}
	kr, err := loadKeyring(os.LookupEnv)
	if err != nil {
		return err
	}
	lc, err := loadLoadConf(os.LookupEnv)
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient(rc.target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(roundRobin))
	if err != nil {
		return fmt.Errorf("клиент gRPC: %w", err)
	}
	defer func() { _ = conn.Close() }()

	m := emulator.NewMetrics()
	fleet, err := emulator.NewFleet(routerv1.NewRouterAgentServiceClient(conn), kr, set, m, logger)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	var before emulator.SourceCounts
	if len(lc.scrapeURLs) > 0 {
		if before, err = scrapeSources(ctx, lc.scrapeURLs); err != nil {
			return err
		}
	}
	logger.Info("нагрузка начата", "routers", set.Routers, "poll_interval", set.PollInterval.String(), "duration", lc.duration.String())
	began := time.Now()
	runCtx, cancel := context.WithTimeout(ctx, lc.duration)
	defer cancel()
	_ = fleet.Run(runCtx)
	elapsed := time.Since(began)

	total, errs := m.PollTotals()
	sum := emulator.Summarize(m.Latencies(), total, errs, elapsed).WithDeliveries(m.Deliveries())
	if len(lc.scrapeURLs) > 0 {
		after, err := scrapeSources(context.Background(), lc.scrapeURLs)
		if err != nil {
			return err
		}
		sum.CacheShare, sum.CacheKnown = emulator.CacheShare(before, after)
	}
	_, err = fmt.Fprintln(out, formatLoadLine(set, sum))
	return err
}

// formatLoadLine — строка сводки: режим, число роутеров и интервал опроса, затем показатели прогона.
func formatLoadLine(set emulator.Settings, sum emulator.LoadSummary) string {
	return fmt.Sprintf("mode=%s routers=%d poll_interval=%s %s", set.Mode, set.Routers, set.PollInterval, sum)
}
