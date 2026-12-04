package emulator

import (
	"bufio"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// LatencyRecorder копирует длительности успешных вызовов PollCommand для p95/p99 в нагрузочной проверке (FR-027).
// Хранит все значения (8 байт на опрос): на прогонах минута-другая — единицы мегабайт. В обычном режиме флота тоже копит,
// поэтому долгий запуск без нагрузочного режима не рассчитан на неограниченное время (см. Metrics.Latencies).
type LatencyRecorder struct {
	mu sync.Mutex
	d  []time.Duration
}

// NewLatencyRecorder создаёт пустой рекордер.
func NewLatencyRecorder() *LatencyRecorder { return &LatencyRecorder{} }

// Observe записывает длительность одного вызова.
func (r *LatencyRecorder) Observe(d time.Duration) {
	r.mu.Lock()
	r.d = append(r.d, d)
	r.mu.Unlock()
}

// Count — число записанных вызовов.
func (r *LatencyRecorder) Count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.d)
}

// Percentile — метод ближайшего ранга: ранг = ceil(p × n). p в (0, 1]; пустой рекордер даёт 0.
func (r *LatencyRecorder) Percentile(p float64) time.Duration {
	r.mu.Lock()
	cp := append([]time.Duration(nil), r.d...)
	r.mu.Unlock()
	if len(cp) == 0 {
		return 0
	}
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	rank := int(math.Ceil(p * float64(len(cp))))
	if rank < 1 {
		rank = 1
	}
	if rank > len(cp) {
		rank = len(cp)
	}
	return cp[rank-1]
}

// SourceCounts — счётчики router_manager_polls_total по источнику ответа.
type SourceCounts struct {
	Cache float64
	DB    float64
}

const pollsMetric = "router_manager_polls_total"

// PollSources суммирует router_manager_polls_total{source="cache"|"db"} из текстового формата Prometheus /metrics сервиса.
func PollSources(r io.Reader) (cache, db float64, err error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, pollsMetric+"{") {
			continue
		}
		end := strings.LastIndexByte(line, '}')
		if end < 0 {
			continue
		}
		labels, rest := line[len(pollsMetric)+1:end], strings.Fields(line[end+1:])
		if len(rest) == 0 {
			return 0, 0, fmt.Errorf("emulator: строка метрики без значения: %q", line)
		}
		v, perr := strconv.ParseFloat(rest[0], 64)
		if perr != nil {
			return 0, 0, fmt.Errorf("emulator: значение метрики %s: %w", pollsMetric, perr)
		}
		switch {
		case strings.Contains(labels, `source="cache"`):
			cache += v
		case strings.Contains(labels, `source="db"`):
			db += v
		}
	}
	return cache, db, sc.Err()
}

// CacheShare — доля ответов из кэша в приросте между снимками; ok = false, если прироста не было.
func CacheShare(before, after SourceCounts) (share float64, ok bool) {
	c, d := after.Cache-before.Cache, after.DB-before.DB
	if c+d <= 0 {
		return 0, false
	}
	return c / (c + d), true
}

// LoadSummary — итог нагрузочного прогона эмулятора.
type LoadSummary struct {
	Elapsed       time.Duration
	Polls, Errors int
	Rate          float64 // опросов в секунду, включая ошибочные
	P50, P95, P99 time.Duration
	Max           time.Duration
	CacheShare    float64
	CacheKnown    bool

	// Задержка выдачи — от created_at команды до получения роутером (опрос и поток сравнимы); команд нет — поля пусты.
	DeliveryCount                                      int
	DeliveryP50, DeliveryP95, DeliveryP99, DeliveryMax time.Duration
}

// Summarize собирает сводку: polls — все опросы (успешные и с ошибкой), errors — из них неудачные.
func Summarize(l *LatencyRecorder, polls, errors int, elapsed time.Duration) LoadSummary {
	s := LoadSummary{Elapsed: elapsed, Polls: polls, Errors: errors,
		P50: l.Percentile(0.50), P95: l.Percentile(0.95), P99: l.Percentile(0.99), Max: l.Percentile(1)}
	if elapsed > 0 {
		s.Rate = float64(polls) / elapsed.Seconds()
	}
	return s
}

// WithDeliveries добавляет в сводку задержку выдачи команд роутерам.
func (s LoadSummary) WithDeliveries(d *LatencyRecorder) LoadSummary {
	s.DeliveryCount = d.Count()
	s.DeliveryP50, s.DeliveryP95, s.DeliveryP99, s.DeliveryMax = d.Percentile(0.50), d.Percentile(0.95), d.Percentile(0.99), d.Percentile(1)
	return s
}

// String — одна строка для отчёта: ключ=значение, как в журнале стенда.
func (s LoadSummary) String() string {
	out := fmt.Sprintf("elapsed=%s polls=%d errors=%d rate=%.1f/s p50=%s p95=%s p99=%s max=%s",
		s.Elapsed.Round(time.Millisecond), s.Polls, s.Errors, s.Rate, s.P50, s.P95, s.P99, s.Max)
	if s.CacheKnown {
		out += fmt.Sprintf(" cache_share=%.1f%%", s.CacheShare*100)
	}
	if s.DeliveryCount > 0 {
		out += fmt.Sprintf(" deliver_n=%d deliver_p50=%s deliver_p95=%s deliver_p99=%s deliver_max=%s",
			s.DeliveryCount, s.DeliveryP50, s.DeliveryP95, s.DeliveryP99, s.DeliveryMax)
	}
	return out
}
