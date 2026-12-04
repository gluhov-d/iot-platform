#!/usr/bin/env bash
# Публикация protos в Nexus из контейнера protos-publish (одноразовая задача compose, точка входа образа).
#
# Версия уже в Nexus с теми же файлами - пропуск, код 0; версия в Nexus с другими файлами - ошибка (выпущенную версию
# не перезаписать, поднимите version в protos/build.gradle.kts); версии нет - проверка совместимости с последним релизом
# (buf lint, buf breaking), сборка, публикация. Аргумент check - только проверка (protos/scripts/check.sh), без записи в Nexus.
# Адрес и учётная запись Nexus - из окружения контейнера; пароль - только в окружении процесса Gradle.
set -euo pipefail

if [[ "${1:-}" == check ]]; then
  exec /workspace/protos/scripts/check.sh
fi

: "${NEXUS_URL:?NEXUS_URL не задан}"
: "${NEXUS_PUBLISH_USER:?NEXUS_PUBLISH_USER не задан}"
: "${NEXUS_PUBLISH_PASSWORD:?NEXUS_PUBLISH_PASSWORD не задан}"
ARTIFACT_PATH="com/github/gluhov/iotplatform/protos"

fail() { printf '[FAIL] %s\n' "$1" >&2; exit 1; }

# HTTP-код url. Nexus перезапускается по нехватке памяти: 000/502/503/504 - ещё не готов, ждём до 180 с
http_code_wait() {
  local url="$1" code deadline=$((SECONDS + 180))
  while :; do
    code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 10 "${url}" || true)"
    case "${code}" in
      000 | 502 | 503 | 504) ;;
      *) printf '%s' "${code}"; return 0 ;;
    esac
    if (( SECONDS + 3 > deadline )); then
      printf '%s' "${code}"
      return 0
    fi
    sleep 3
  done
}

cd /workspace

version="$(./gradlew -q --offline --no-daemon :protos:properties --property version | sed -n 's/^version: //p')"
[[ -n "${version}" ]] || fail "не удалось определить version из protos/build.gradle.kts"
echo "==> protos ${version}, Nexus ${NEXUS_URL}"

base="${NEXUS_URL}/repository/maven-releases/${ARTIFACT_PATH}/${version}"
code="$(http_code_wait "${base}/protos-${version}.pom")"
case "${code}" in
  200)
    tmp="$(mktemp -d)"
    curl -fsS --max-time 60 -o "${tmp}/protos.jar" "${base}/protos-${version}.jar" ||
      fail "protos-${version}.jar: не скачать из Nexus"
    mkdir "${tmp}/released"
    (cd "${tmp}/released" && jar xf "${tmp}/protos.jar" proto buf.yaml) ||
      fail "protos-${version}.jar: не распаковать"
    if diff -r "${tmp}/released/proto" protos/proto >/dev/null 2>&1 && cmp -s "${tmp}/released/buf.yaml" protos/buf.yaml; then
      echo "==> protos ${version} уже в Nexus, файлы совпадают: публиковать нечего"
      exit 0
    fi
    diff -r "${tmp}/released/proto" protos/proto || true
    fail "protos ${version} уже выпущена с другими файлами: выпущенную версию не перезаписать, поднимите version в protos/build.gradle.kts"
    ;;
  404) ;;
  *) fail "Nexus ${NEXUS_URL}: не удалось проверить версию ${version} (HTTP ${code})" ;;
esac

# Проверка совместимости выполняется задачей publish до загрузки (dependsOn в protos/build.gradle.kts)
ORG_GRADLE_PROJECT_nexusUsername="${NEXUS_PUBLISH_USER}" \
ORG_GRADLE_PROJECT_nexusPassword="${NEXUS_PUBLISH_PASSWORD}" \
  ./gradlew --no-daemon --console=plain :protos:build :protos:publish -PnexusUrl="${NEXUS_URL}"
echo "==> protos ${version} опубликована"
