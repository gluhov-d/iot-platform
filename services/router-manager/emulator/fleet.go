package emulator

import (
	"context"
	"errors"
	"log/slog"
	"math/rand"
	"strconv"
	"sync"
	"time"

	routerv1 "github.com/gluhov-d/iot-platform/services/router-manager/internal/gen/iotplatform/router/v1"
	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

// Fleet — флот роутеров, работающих через один клиент RouterAgentService.
type Fleet struct {
	client routerv1.RouterAgentServiceClient
	kr     routerauth.Keyring
	set    Settings
	m      *Metrics
	log    *slog.Logger
	ids    []string
}

// NewFleet проверяет параметры и создаёт флот; роутеры стартуют в Run.
// Клиент — сгенерированный RouterAgentServiceClient (с round_robin по dns:/// у программы, R11).
func NewFleet(client routerv1.RouterAgentServiceClient, kr routerauth.Keyring, set Settings, m *Metrics, logger *slog.Logger) (*Fleet, error) {
	if err := set.validate(); err != nil {
		return nil, err
	}
	if client == nil {
		return nil, errors.New("emulator: нет клиента RouterAgentService")
	}
	if m == nil {
		m = NewMetrics()
	}
	if logger == nil {
		logger = slog.Default()
	}
	ids := make([]string, 0, set.Routers)
	for i := 1; i <= set.Routers; i++ {
		ids = append(ids, set.Prefix+strconv.Itoa(i))
	}
	// Пробная подпись проверяет идентификаторы до старта: недопустимый префикс — ошибка сразу, а не в журнале.
	if _, err := SignMetadata(kr, routerauth.Call{FullMethod: pollFullMethod, RouterID: ids[0]}, time.Now()); err != nil {
		return nil, errors.New("emulator: идентификатор роутера недопустим для подписи (проверьте EMULATOR_ROUTER_PREFIX)")
	}
	return &Fleet{client: client, kr: kr, set: set, m: m, log: logger, ids: ids}, nil
}

// Run запускает роутеров и блокируется до отмены ctx. Возвращает nil, когда все роутеры остановлены.
func (f *Fleet) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for i, id := range f.ids {
		rt := &router{
			id:     id,
			client: f.client,
			kr:     f.kr,
			set:    f.set,
			rnd:    rand.New(rand.NewSource(f.set.Seed + int64(i))),
			m:      f.m,
			log:    f.log.With("router_id", id),
			now:    time.Now,
		}
		var start time.Duration
		if f.set.StartJitter > 0 {
			start = time.Duration(rt.rnd.Int63n(int64(f.set.StartJitter) + 1))
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			rt.run(ctx, start)
		}()
	}
	wg.Wait()
	return nil
}
