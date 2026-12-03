package redis

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// fakeCmdable — заглушка клиента: запоминает аргументы Do и отдаёт заранее заданный ответ.
type fakeCmdable struct {
	args  []any
	reply *goredis.Cmd
}

func (f *fakeCmdable) Do(_ context.Context, args ...any) *goredis.Cmd {
	f.args = args
	return f.reply
}

func TestReplayRemember_SetNXWithKeyAndTTL(t *testing.T) {
	tests := []struct {
		name      string
		reply     *goredis.Cmd
		wantFirst bool
		wantErr   bool
	}{
		{"ключа не было — записан впервые", goredis.NewCmdResult("OK", nil), true, false},
		{"ключ уже есть — повтор", goredis.NewCmdResult(nil, goredis.Nil), false, false},
		{"сбой Redis — ошибка", goredis.NewCmdResult(nil, errors.New("connection refused")), false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakeCmdable{reply: tt.reply}
			first, err := NewReplay(fake).Remember(context.Background(), "router-1", "c2lnbmF0dXJl", 120*time.Second)
			if (err != nil) != tt.wantErr {
				t.Fatalf("ошибка = %v, ожидалась ошибка: %v", err, tt.wantErr)
			}
			if first != tt.wantFirst {
				t.Fatalf("first = %v, ожидалось %v", first, tt.wantFirst)
			}
			want := []any{"SET", "router:sig:v1:router-1:c2lnbmF0dXJl", "1", "NX", "PX", int64(120000)}
			if !reflect.DeepEqual(fake.args, want) {
				t.Fatalf("команда = %v, ожидалось %v", fake.args, want)
			}
		})
	}
}
