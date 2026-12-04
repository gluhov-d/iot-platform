package redis

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

// Строки клиента go-redis (Sentinel, пул) идут в журнал сервиса JSON-записями, а не текстом «redis: …» в stdout (FR-023).
func TestSlogLogger_PrintfWritesJSONRecord(t *testing.T) {
	tests := []struct {
		name      string
		format    string
		args      []any
		wantLevel string
		wantMsg   string
	}{
		{
			name:      "сообщение Sentinel",
			format:    "sentinel: new master=%q addr=%q",
			args:      []any{"platform-redis", "10.0.0.1:6379"},
			wantLevel: "INFO",
			wantMsg:   `sentinel: new master="platform-redis" addr="10.0.0.1:6379"`,
		},
		{
			name:      "ошибка",
			format:    "sentinel: GetMasterAddrByName master=%q failed: %s",
			args:      []any{"platform-redis", "dial tcp: i/o timeout"},
			wantLevel: "WARN",
			wantMsg:   `sentinel: GetMasterAddrByName master="platform-redis" failed: dial tcp: i/o timeout`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			l := NewSlogLogger(slog.New(slog.NewJSONHandler(&buf, nil)))
			l.Printf(context.Background(), tt.format, tt.args...)

			line := strings.TrimSpace(buf.String())
			var rec map[string]any
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				t.Fatalf("строка не JSON: %q (%v)", line, err)
			}
			if rec["level"] != tt.wantLevel {
				t.Fatalf("level = %v, ожидался %s", rec["level"], tt.wantLevel)
			}
			if rec["msg"] != tt.wantMsg {
				t.Fatalf("msg = %q, ожидалось %q", rec["msg"], tt.wantMsg)
			}
			if rec["component"] != "go-redis" {
				t.Fatalf("component = %v, ожидалось go-redis", rec["component"])
			}
		})
	}
}
