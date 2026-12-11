// Package archtest проверяет границы пакетов router-manager (FR-025, AGENTS.md: домен не зависит от адаптеров).
package archtest

import (
	"os/exec"
	"strings"
	"testing"
)

const modulePath = "github.com/gluhov-d/iot-platform/services/router-manager"

// Запрещённые зависимости домена: префиксы путей, включая вложенные пакеты.
var forbiddenPrefixes = []string{
	modulePath + "/internal/adapter",
	modulePath + "/internal/observability",
	modulePath + "/internal/gen",
	"github.com/jackc/pgx",
	"github.com/redis/go-redis",
	"google.golang.org/grpc",
}

// forbiddenImports возвращает зависимости из списка, которые попадают под запрещённые префиксы.
func forbiddenImports(deps []string) []string {
	var bad []string
	for _, dep := range deps {
		for _, p := range forbiddenPrefixes {
			if dep == p || strings.HasPrefix(dep, p+"/") {
				bad = append(bad, dep)
				break
			}
		}
	}
	return bad
}

// domainDeps возвращает транзитивные зависимости всех пакетов internal/domain/... (go list -deps).
func domainDeps(t *testing.T) []string {
	t.Helper()
	cmd := exec.Command("go", "list", "-deps", "-f", "{{.ImportPath}}", "./internal/domain/...")
	cmd.Dir = "../.." // корень модуля services/router-manager
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list -deps: %v\n%s", err, out)
	}
	return strings.Fields(string(out))
}

// TestDomainDoesNotDependOnAdaptersOrInfrastructure — пакеты домена не тянут адаптеры, наблюдаемость,
// сгенерированный gRPC-код, pgx, go-redis и grpc.
func TestDomainDoesNotDependOnAdaptersOrInfrastructure(t *testing.T) {
	deps := domainDeps(t)
	if len(deps) == 0 {
		t.Fatalf("go list не вернул зависимости домена")
	}
	if bad := forbiddenImports(deps); len(bad) != 0 {
		t.Fatalf("домен зависит от запрещённых пакетов: %v", bad)
	}
}

// TestForbiddenRulesCatchInjectedImports — правило срабатывает на каждый запрещённый вид зависимости
// и не срабатывает на разрешённые (стандартная библиотека, сам домен).
func TestForbiddenRulesCatchInjectedImports(t *testing.T) {
	injected := []string{
		"context",
		modulePath + "/internal/domain/model",
		modulePath + "/internal/adapter/out/postgres",
		modulePath + "/internal/adapter/in/grpc",
		modulePath + "/internal/observability",
		modulePath + "/internal/gen/iotplatform/router/v1",
		"github.com/jackc/pgx/v5",
		"github.com/redis/go-redis/v9",
		"google.golang.org/grpc/codes",
		"google.golang.org/protobuf/proto",
	}
	want := []string{
		modulePath + "/internal/adapter/out/postgres",
		modulePath + "/internal/adapter/in/grpc",
		modulePath + "/internal/observability",
		modulePath + "/internal/gen/iotplatform/router/v1",
		"github.com/jackc/pgx/v5",
		"github.com/redis/go-redis/v9",
		"google.golang.org/grpc/codes",
	}
	got := forbiddenImports(injected)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("запрещённые зависимости:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
