package routerauth

import (
	"testing"
	"time"
)

// Горячий путь опроса (FR-027): на каждый PollCommand сервис выводит ключ роутера, строит строку подписи и считает HMAC
// (Verify); эмулятор делает то же при Sign. Замер — go test -bench=. -benchmem ./internal/routerauth/ (отчёт docs/load).
func benchCall() Call {
	return Call{FullMethod: "/iotplatform.router.v1.RouterAgentService/PollCommand", RouterID: "emu-router-000123"}
}

func BenchmarkVerifyPoll(b *testing.B) {
	k, err := NewKeyring(masterKeys("k1", "bench-master-key-material-0123456789"), "k1", 60*time.Second)
	if err != nil {
		b.Fatal(err)
	}
	now := time.Unix(1_800_000_000, 0)
	meta, err := k.Sign(benchCall(), now)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := k.Verify(benchCall(), meta, now); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSignPoll(b *testing.B) {
	k, err := NewKeyring(masterKeys("k1", "bench-master-key-material-0123456789"), "k1", 60*time.Second)
	if err != nil {
		b.Fatal(err)
	}
	now := time.Unix(1_800_000_000, 0)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := k.Sign(benchCall(), now); err != nil {
			b.Fatal(err)
		}
	}
}
