#!/bin/sh
# Генерация Go-кода контракта router-manager (ADR-0024): protos-<версия>.jar из Nexus (maven-public) → распаковка во
# временный каталог → buf generate с локальными плагинами (buf.gen.yaml) → internal/gen. Запускается в контейнере
# golang (make rm-generate). Адрес Nexus и версия — только из окружения: NEXUS_URL, PROTOS_VERSION.
set -eu

: "${NEXUS_URL:?NEXUS_URL не задан: адрес Nexus, например http://nexus:8081}"
: "${PROTOS_VERSION:?PROTOS_VERSION не задан: версия protos, например 1.0.0}"

RM_DIR=$(cd "$(dirname "$0")/.." && pwd)
export PATH="/go/bin:$PATH"

# Инструменты ставятся один раз в том `iot-rm-gobin`; повторный запуск берёт готовые.
ensure_tool() {
  if ! "$1" --version 2>/dev/null | grep -qF "$2"; then
    echo "==> установка $3"
    go install "$3"
  fi
}
ensure_tool buf 1.47.2 github.com/bufbuild/buf/cmd/buf@v1.47.2
ensure_tool protoc-gen-go v1.36.6 google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.6
ensure_tool protoc-gen-go-grpc 1.5.1 google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1

WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

JAR_URL="${NEXUS_URL%/}/repository/maven-public/com/github/gluhov/iotplatform/protos/${PROTOS_VERSION}/protos-${PROTOS_VERSION}.jar"
echo "==> скачивание protos-${PROTOS_VERSION}.jar из Nexus"
# Тайм-ауты и повторы: Nexus, принявший соединение и не ответивший (перезапуск, сборка мусора), не вешает сборку.
curl -fsS --connect-timeout 10 --max-time 60 --retry 5 --retry-delay 10 --retry-all-errors -o "$WORK/protos.jar" "$JAR_URL" \
  || { echo "!!! не удалось скачать protos-${PROTOS_VERSION}.jar из Nexus ($NEXUS_URL): опубликована ли версия?" >&2; exit 1; }

# В jar — proto/** и buf.yaml (см. protos/build.gradle.kts). unzip в образе нет, распаковка — stdlib Python.
python3 -I -m zipfile -e "$WORK/protos.jar" "$WORK/module"
if [ ! -f "$WORK/module/buf.yaml" ] || [ ! -d "$WORK/module/proto" ]; then
  echo "!!! в protos-${PROTOS_VERSION}.jar нет buf.yaml или proto/" >&2
  exit 1
fi

cd "$RM_DIR"
rm -rf internal/gen
echo "==> buf generate: protos-${PROTOS_VERSION} → internal/gen"
buf generate --template buf.gen.yaml "$WORK/module"

for f in iotplatform/router/v1/router_manager.pb.go iotplatform/router/v1/router_manager_grpc.pb.go; do
  if [ ! -f "internal/gen/$f" ]; then
    echo "!!! генерация не создала internal/gen/$f" >&2
    exit 1
  fi
done
echo "==> сгенерировано:"
find internal/gen -type f | sort
