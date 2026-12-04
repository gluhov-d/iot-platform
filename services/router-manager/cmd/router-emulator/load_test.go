package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gluhov-d/iot-platform/services/router-manager/emulator"
)

func TestLoadLoadConf_ValidAndOptionalScrape(t *testing.T) {
	env := fullEnv()
	env["EMULATOR_LOAD_DURATION"] = "90s"
	lc, err := loadLoadConf(lookupOf(env))
	if err != nil {
		t.Fatalf("loadLoadConf: %v", err)
	}
	if lc.duration != 90*time.Second || len(lc.scrapeURLs) != 0 {
		t.Errorf("lc = %+v, ожидалось 90s без адресов метрик", lc)
	}
	env["EMULATOR_LOAD_SCRAPE_URLS"] = "http://a:8081/metrics, http://b:8081/metrics"
	lc, err = loadLoadConf(lookupOf(env))
	if err != nil || len(lc.scrapeURLs) != 2 || lc.scrapeURLs[1] != "http://b:8081/metrics" {
		t.Errorf("lc = %+v, err = %v, ожидалось два адреса без пробелов", lc, err)
	}
}

func TestLoadLoadConf_BadValuesNameVariable(t *testing.T) {
	cases := []struct{ name, value, want string }{
		{"EMULATOR_LOAD_DURATION", "", "EMULATOR_LOAD_DURATION"},
		{"EMULATOR_LOAD_DURATION", "минута", "EMULATOR_LOAD_DURATION"},
		{"EMULATOR_LOAD_DURATION", "0s", "EMULATOR_LOAD_DURATION"},
		{"EMULATOR_LOAD_SCRAPE_URLS", "ftp://x/metrics", "EMULATOR_LOAD_SCRAPE_URLS"},
	}
	for _, tc := range cases {
		env := fullEnv()
		env["EMULATOR_LOAD_DURATION"] = "30s"
		env[tc.name] = tc.value
		if _, err := loadLoadConf(lookupOf(env)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s=%q: ошибка %v, ожидалось упоминание %s", tc.name, tc.value, err, tc.want)
		}
	}
}

// scrapeSources складывает router_manager_polls_total по всем экземплярам.
func TestScrapeSources_SumsAcrossInstances(t *testing.T) {
	serve := func(cache, db int) string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			fmt.Fprintf(w, "router_manager_polls_total{result=\"empty\",source=\"cache\"} %d\nrouter_manager_polls_total{result=\"empty\",source=\"db\"} %d\n", cache, db)
		}))
		t.Cleanup(srv.Close)
		return srv.URL + "/metrics"
	}
	got, err := scrapeSources(context.Background(), []string{serve(10, 2), serve(5, 3)})
	if err != nil {
		t.Fatalf("scrapeSources: %v", err)
	}
	if got != (emulator.SourceCounts{Cache: 15, DB: 5}) {
		t.Errorf("сумма = %+v, ожидалось {15 5}", got)
	}
}

func TestScrapeSources_HTTPErrorIsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(500) }))
	defer srv.Close()
	if _, err := scrapeSources(context.Background(), []string{srv.URL + "/metrics"}); err == nil {
		t.Fatal("ответ 500 должен быть ошибкой")
	}
}

// Строка сводки называет режим: прогоны опроса и потока различимы в отчёте.
func TestFormatLoadLine_NamesMode(t *testing.T) {
	set := emulator.Settings{Mode: emulator.ModeWatch, Routers: 50, PollInterval: 10 * time.Second}
	line := formatLoadLine(set, emulator.Summarize(emulator.NewLatencyRecorder(), 0, 0, time.Second))
	for _, want := range []string{"mode=watch", "routers=50", "poll_interval=10s"} {
		if !strings.Contains(line, want) {
			t.Errorf("в строке нет %q: %s", want, line)
		}
	}
}
