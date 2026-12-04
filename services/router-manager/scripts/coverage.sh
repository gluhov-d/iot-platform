#!/bin/sh
# Покрытие строк пакетов домена, конфигурации, проверки подписи роутера, входящего адаптера gRPC и наблюдаемости
# (make rm-coverage, в контейнере golang). Порог — COVERAGE_MIN процентов по всем перечисленным пакетам вместе.
# Если пакетов с кодом нет — сообщение и код 0: порог применяется, когда код появился.
set -eu

COVERAGE_MIN=${COVERAGE_MIN:-70}
PATTERNS="./internal/domain/... ./internal/config ./internal/routerauth ./internal/adapter/in/grpc/... ./internal/observability"

RM_DIR=$(cd "$(dirname "$0")/.." && pwd)
cd "$RM_DIR"

# По одному шаблону: `go list` прерывается целиком, если какой-то шаблон не совпал ни с одним каталогом.
PKGS=$(for p in $PATTERNS; do
  go list -e -f '{{if or .GoFiles .CgoFiles}}{{.ImportPath}}{{end}}' "$p" 2>/dev/null || true
done | sed '/^$/d')
if [ -z "$PKGS" ]; then
  echo "покрытие: в $PATTERNS нет пакетов с кодом — проверять нечего (код 0)"
  exit 0
fi
COVERPKG=$(echo "$PKGS" | paste -sd, -)

go test -race -count=1 -coverpkg="$COVERPKG" -coverprofile=coverage.out $PKGS
TOTAL=$(go tool cover -func=coverage.out | awk '/^total:/ {print $3}')
echo "покрытие строк: ${TOTAL:-нет данных} (порог ${COVERAGE_MIN} %)"
if [ -z "$TOTAL" ] || ! awk -v p="${TOTAL%\%}" -v m="$COVERAGE_MIN" 'BEGIN { exit !(p + 0 >= m + 0) }'; then
  echo "!!! покрытие ниже порога ${COVERAGE_MIN} %" >&2
  exit 1
fi
