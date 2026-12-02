#!/usr/bin/env bash
# Тест совместимости контракта protos (ADR-0024): запускает ту же проверку, что публикация, - задачу Gradle
# checkProtosCompatibility (buf lint и buf breaking WIRE_JSON) - на вариантах из protos/src/test/compat/:
#   removed-field       - удалено поле без reserved: нарушение, код ≠ 0, в выводе текст buf «was deleted without reserving»;
#   renamed-enum-value  - переименовано значение enum: нарушение, код ≠ 0, в выводе текст buf «changed name from»;
#   added-field         - добавлено поле: совместимо, код 0.
# Базовая версия - текущий контракт protos/ (вместо релиза из Nexus, через -PprotosBaselineDir).
# Запуск из корня репозитория в среде с buf в PATH (контейнер protos-publish или образ сборки).
set -uo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
compat="${root}/protos/src/test/compat"
work="$(mktemp -d)"
trap 'rm -rf "${work}"' EXIT
failures=0

# check_variant <вариант> <ожидаемый код: 0 или 1> [фрагмент текста buf, который должен быть в выводе]
check_variant() {
  local name="$1" want="$2" marker="${3:-}" module="${work}/$1" out code verdict
  mkdir -p "${module}"
  cp "${root}/protos/buf.yaml" "${module}/buf.yaml"
  cp -R "${compat}/${name}/proto" "${module}/proto"
  out="$(cd "${root}" && ./gradlew --console=plain --no-daemon :protos:checkProtosCompatibility \
    -PprotosModuleDir="${module}" -PprotosBaselineDir="${root}/protos" 2>&1)"
  code=$?
  if [[ "${want}" == 0 ]]; then
    [[ "${code}" == 0 ]] && verdict=OK || verdict=FAIL
  else
    if [[ "${code}" != 0 ]] && { [[ -z "${marker}" ]] || grep -qF -- "${marker}" <<<"${out}"; }; then
      verdict=OK
    else
      verdict=FAIL
    fi
  fi
  if [[ "${verdict}" == OK ]]; then
    echo "[OK]   ${name}: код ${code}$([[ -n "${marker}" ]] && echo ", в выводе: «${marker}»")"
  else
    echo "[FAIL] ${name}: код ${code}, ожидался $([[ "${want}" == 0 ]] && echo 0 || echo 'не 0 с «'"${marker}"'» в выводе')"
    tail -n 25 <<<"${out}" | sed 's/^/       /'
    failures=$((failures + 1))
  fi
}

check_variant removed-field 1 "was deleted without reserving"
check_variant renamed-enum-value 1 "changed name from"
check_variant added-field 0

if (( failures > 0 )); then
  echo "compat-test: провалено сценариев: ${failures}"
  exit 1
fi
echo "compat-test: все сценарии как ожидалось"
