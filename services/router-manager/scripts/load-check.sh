#!/usr/bin/env bash
# Нагрузочная проверка router-manager (FR-027): эмулятор в режиме load, два прогона — с негативным кэшем и без него
# (ROUTER_NEG_CACHE_ENABLED=false), нагрузка на базу по pg_stat_statements, профиль CPU pprof под нагрузкой; затем два
# прогона «опрос против потока» (EMULATOR_MODE=poll и watch, кэш включён) с командами, которые создаются во время прогона
# (CreateCommand с сервисным токеном Keycloak, как в quick-check.sh): задержка выдачи по created_at (deliver_* в сводке
# эмулятора), нагрузка на базу и счётчик выдач потоку по причинам (initial, notify, fallback).
#
# services/router-manager/scripts/load-check.sh      (или make rm-load)
#
# Только для ОДНОРАЗОВОГО проверочного стенда (отдельный COMPOSE_PROJECT_NAME): скрипт пересоздаёт router-manager,
# очищает очередь команд (TRUNCATE router_commands CASCADE) и, если задано RM_LOAD_RESTART_POSTGRES=yes, перезапускает
# postgres стенда с pg_stat_statements (том остаётся). Данные стенда уничтожаются, поэтому без RM_LOAD_CONFIRM_DISPOSABLE=yes
# скрипт отказывается работать, не тронув стенд (так же, как make backup-check требует CONFIRM=yes).
# Стенд поднят: make up PROFILES=observability, make rm-emulator-up (эмулятор флота скрипт останавливает на время прогона).
#
# Обязательное подтверждение: RM_LOAD_CONFIRM_DISPOSABLE=yes (стенд одноразовый, его данные не жалко).
# Параметры (необязательные, переменные RM_LOAD_*): ROUTERS (по умолчанию 2000), POLL_INTERVAL (1s), DURATION (60s),
# PROFILE_SECONDS (20), OUT (каталог результатов, по умолчанию /tmp/rm-load-<время>), COMPARE_WATCH (yes; no — только
# прогоны кэша), CREATE_WORKERS (4 — параллельных создателей команд; скорость ограничена запуском контейнера grpcurl на
# каждый вызов, число созданных команд — в created-<прогон>.txt и в сводке).
# Секреты .env не читаются и не печатаются: эмулятор получает их из Compose. Совместим с bash 3.2 (macOS).

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
COMPOSE=(docker compose --env-file "${ROOT_DIR}/.env" -f "${ROOT_DIR}/infrastructure/docker-compose.yaml")
COMPOSE_LOAD=("${COMPOSE[@]}" -f "${ROOT_DIR}/infrastructure/docker-compose.load.yaml")
NET="iot-net"
CURL_IMAGE="curlimages/curl:8.11.1"
GO_IMAGE="golang:1.26.11-bookworm"
ROUTERS="${RM_LOAD_ROUTERS:-2000}"
POLL_INTERVAL="${RM_LOAD_POLL_INTERVAL:-1s}"
DURATION="${RM_LOAD_DURATION:-60s}"
PROFILE_SECONDS="${RM_LOAD_PROFILE_SECONDS:-20}"
OUT="${RM_LOAD_OUT:-/tmp/rm-load-$(date +%Y%m%d-%H%M%S)}"
METRICS_PORT="8081"
COMPARE_WATCH="${RM_LOAD_COMPARE_WATCH:-yes}"
CREATE_WORKERS="${RM_LOAD_CREATE_WORKERS:-4}"
GRPC_IMAGE="fullstorydev/grpcurl:v1.9.3"

fail() { printf '  [FAIL] %s\n' "$1" >&2; exit 1; }
say()  { printf '==> %s\n' "$1"; }
mkdir -p "${OUT}" || fail "нет каталога результатов ${OUT}"

# Значение переменной из окружения, которое Compose подставил из .env (сам файл не читается и не печатается)
env_dump=""
env_value() { sed -n "s/^$1=//p" <<<"${env_dump}"; }
# Длительность вида 60s, 2m в целые секунды
dur_sec() {
  case "$1" in
    *m) echo $(( ${1%m} * 60 )) ;;
    *s) echo "${1%s}" ;;
    *)  echo "$1" ;;
  esac
}

psql_commands() { "${COMPOSE[@]}" exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d iot_commands -At -F "|" -v ON_ERROR_STOP=1' <<<"$1"; }

# Адреса /metrics экземпляров router-manager по IP в сети стенда (порты на хост не публикуются)
replica_urls() {
  local ids id ip urls=""
  ids="$("${COMPOSE[@]}" ps -q router-manager)"
  [ -n "${ids}" ] || fail "router-manager не запущен: сначала make up"
  for id in ${ids}; do
    ip="$(docker inspect -f "{{(index .NetworkSettings.Networks \"${NET}\").IPAddress}}" "${id}")"
    [ -n "${ip}" ] || fail "у ${id} нет адреса в сети ${NET}"
    urls="${urls:+${urls},}http://${ip}:${METRICS_PORT}/metrics"
  done
  printf '%s' "${urls}"
}

wait_healthy() {
  local i n
  for i in $(seq 1 60); do
    n="$("${COMPOSE[@]}" ps --format '{{.Health}}' router-manager | grep -c '^healthy$' || true)"
    [ "${n}" -ge 2 ] && return 0
    sleep 2
  done
  fail "router-manager не стал healthy за 120 с"
}

# Подтверждение до любых действий над стендом: очередь команд очищается, данные пропадают
env_dump="$("${COMPOSE[@]}" config --environment < /dev/null 2>/dev/null)" || env_dump=""
[ "${RM_LOAD_CONFIRM_DISPOSABLE:-}" = "yes" ] \
  || fail "скрипт очищает очередь команд и пересоздаёт router-manager в проекте Compose '$(env_value COMPOSE_PROJECT_NAME)': только для одноразового стенда; подтверждение — RM_LOAD_CONFIRM_DISPOSABLE=yes"

say "pg_stat_statements"
libs="$(psql_commands 'SHOW shared_preload_libraries;' 2>/dev/null)"
if ! grep -q pg_stat_statements <<<"${libs}"; then
  [ "${RM_LOAD_RESTART_POSTGRES:-}" = "yes" ] \
    || fail "в postgres не загружен pg_stat_statements; перезапуск postgres стенда — RM_LOAD_RESTART_POSTGRES=yes (только одноразовый стенд)"
  "${COMPOSE_LOAD[@]}" up -d --no-deps --wait --force-recreate postgres || fail "postgres не перезапущен"
fi
psql_commands 'CREATE EXTENSION IF NOT EXISTS pg_stat_statements;' >/dev/null || fail "расширение pg_stat_statements не создано"
echo "  [OK]   pg_stat_statements включён"

"${COMPOSE[@]}" --profile emulator stop router-emulator >/dev/null 2>&1 || true

# Один прогон: $1 — метка (cache-on|cache-off), $2 — значение ROUTER_NEG_CACHE_ENABLED
run_mode() {
  local label="$1" cache="$2" urls summary prof_pid pprof_base
  say "прогон ${label}: ROUTER_NEG_CACHE_ENABLED=${cache}, ${ROUTERS} роутеров, интервал ${POLL_INTERVAL}, ${DURATION}"
  ROUTER_NEG_CACHE_ENABLED="${cache}" ROUTER_PPROF_ENABLED=true \
    "${COMPOSE[@]}" up -d --no-deps --force-recreate router-manager >/dev/null 2>&1 || fail "router-manager не пересоздан (${label})"
  wait_healthy
  urls="$(replica_urls)"
  psql_commands 'SELECT pg_stat_statements_reset();' >/dev/null || fail "сброс статистики не выполнен"

  # Профиль CPU снимается в середине прогона с первого экземпляра
  # urls — адреса /metrics; pprof отдаётся с того же порта, но без суффикса /metrics
  pprof_base="${urls%%,*}"
  pprof_base="${pprof_base%/metrics}"
  ( sleep 15; docker run --rm --network "${NET}" -v "${OUT}:/out" "${CURL_IMAGE}" -sf -o "/out/cpu-${label}.pprof" \
      "${pprof_base}/debug/pprof/profile?seconds=${PROFILE_SECONDS}" >/dev/null 2>&1 ) &
  prof_pid=$!
  summary="$("${COMPOSE[@]}" --profile emulator run --rm -T --no-deps \
    -e EMULATOR_MODE=poll -e EMULATOR_ROUTERS="${ROUTERS}" -e EMULATOR_POLL_INTERVAL="${POLL_INTERVAL}" -e EMULATOR_FAILURE_RATE=0 -e EMULATOR_SILENT_RATE=0 \
    -e EMULATOR_LOAD_DURATION="${DURATION}" -e EMULATOR_LOAD_SCRAPE_URLS="${urls}" router-emulator load 2>"${OUT}/emulator-${label}.log")" \
    || fail "эмулятор load завершился с ошибкой (${label}): ${OUT}/emulator-${label}.log"
  wait "${prof_pid}" 2>/dev/null || true
  echo "${summary}" | tee "${OUT}/summary-${label}.txt"

  psql_commands "SELECT 'db_calls_total', COALESCE(sum(calls),0), round(COALESCE(sum(total_exec_time),0)::numeric,1) FROM pg_stat_statements WHERE query ILIKE '%router_commands%' AND query NOT ILIKE '%pg_stat_statements%';" \
    | tee "${OUT}/db-${label}.txt"
  psql_commands "SELECT calls, round(total_exec_time::numeric,1), round(mean_exec_time::numeric,3), left(regexp_replace(query, '\s+', ' ', 'g'), 70) FROM pg_stat_statements WHERE query ILIKE '%router_commands%' AND query NOT ILIKE '%pg_stat_statements%' ORDER BY calls DESC LIMIT 5;" \
    | tee -a "${OUT}/db-${label}.txt"
  if [ -s "${OUT}/cpu-${label}.pprof" ]; then
    docker run --rm -v "${OUT}:/out" "${GO_IMAGE}" go tool pprof -top -nodecount=12 "/out/cpu-${label}.pprof" 2>/dev/null \
      | tee "${OUT}/top-${label}.txt" | sed -n 1,18p
  else
    echo "  [WARN] профиль CPU ${label} не снят"
  fi
}

run_mode cache-on true
run_mode cache-off false

# ------------------------------------------------------------------------------
# Опрос против потока (FR-027, ADR-0028): одинаковая нагрузка, кэш включён, команды создаются во время прогона.

# Сервисный токен Keycloak (client credentials, router-manager-consumer); секрет — через stdin curl, в вывод не попадает.
fetch_token() {
  local secret realm kc_port response
  env_dump="$("${COMPOSE[@]}" config --environment < /dev/null)" || fail "docker compose config: не удалось прочитать .env"
  secret="$(env_value ROUTER_MANAGER_CONSUMER_SECRET)"
  realm="$(env_value KEYCLOAK_REALM)"
  kc_port="$("${COMPOSE[@]}" port keycloak 8080 < /dev/null 2>/dev/null | sed -n '1s/.*:\([0-9][0-9]*\)$/\1/p')"
  [ -n "${secret}" ] && [ -n "${realm}" ] && [ -n "${kc_port}" ] \
    || fail "ROUTER_MANAGER_CONSUMER_SECRET, KEYCLOAK_REALM или порт Keycloak не заданы"
  response="$(curl -sS --max-time 10 -K - <<CFG 2>/dev/null || true
url = "http://localhost:${kc_port}/realms/${realm}/protocol/openid-connect/token"
data = "grant_type=client_credentials"
data = "client_id=router-manager-consumer"
data-urlencode = "client_secret=${secret}"
CFG
)"
  TOKEN="$(sed -n 's/.*"access_token":"\([^"]*\)".*/\1/p' <<<"${response}")"
  response=""
  secret=""
  [ -n "${TOKEN}" ] || fail "Keycloak не выдал токен (realm ${realm}, порт ${kc_port})"
}

# Один создатель команд: до момента $3 (секунды эпохи) создаёт команды случайным роутерам флота эмулятора.
# $1 — метка прогона, $2 — номер создателя. Успех — строка в created-<метка>.txt, отказ — в create-errors-<метка>.log.
create_worker() {
  local label="$1" worker="$2" deadline="$3" seq=0 router out
  while [ "$(date +%s)" -lt "${deadline}" ]; do
    seq=$((seq + 1))
    router="${EMU_PREFIX}$(( (RANDOM % ROUTERS) + 1 ))"
    if out="$(docker run --rm --network "${NET}" "${GRPC_IMAGE}" -plaintext -H "authorization: Bearer ${TOKEN}" \
      -d "{\"router_id\":\"${router}\",\"type\":\"COMMAND_TYPE_REBOOT\",\"request_id\":\"load-${label}-${RUN_ID}-${worker}-${seq}\"}" \
      "router-manager:${GRPC_PORT}" iotplatform.router.v1.RouterAdminService/CreateCommand < /dev/null 2>&1)"; then
      echo ok >> "${OUT}/created-${label}.txt"
    else
      printf '%s\n' "${out}" | head -c 300 >> "${OUT}/create-errors-${label}.log"
      echo >> "${OUT}/create-errors-${label}.log"
    fi
  done
}

# Счётчик router_manager_watch_deliveries_total{trigger} по всем экземплярам (после прогона; счётчики с запуска экземпляра)
watch_deliveries() {
  local urls="$1" u
  for u in ${urls//,/ }; do
    docker run --rm --network "${NET}" "${CURL_IMAGE}" -sf "${u}" 2>/dev/null | grep '^router_manager_watch_deliveries_total'
  done
}

# Один прогон: $1 — режим эмулятора (poll|watch)
run_delivery() {
  local mode="$1" label="delivery-$1" urls summary workers i dur_s deadline start_at
  say "прогон ${label}: EMULATOR_MODE=${mode}, ${ROUTERS} роутеров, интервал ${POLL_INTERVAL}, ${DURATION}, создателей команд ${CREATE_WORKERS}"
  ROUTER_NEG_CACHE_ENABLED=true ROUTER_PPROF_ENABLED=true \
    "${COMPOSE[@]}" up -d --no-deps --force-recreate router-manager >/dev/null 2>&1 || fail "router-manager не пересоздан (${label})"
  wait_healthy
  urls="$(replica_urls)"
  # Команды прошлого прогона (невыданные) исказили бы задержку выдачи по created_at: стенд одноразовый, очередь очищается вместе с журналом событий (внешний ключ)
  psql_commands 'TRUNCATE router_commands CASCADE;' >/dev/null || fail "очередь команд не очищена (${label})"
  psql_commands 'SELECT pg_stat_statements_reset();' >/dev/null || fail "сброс статистики не выполнен"
  : > "${OUT}/created-${label}.txt"
  rm -f "${OUT}/create-errors-${label}.log"

  # Создатели стартуют через 5 с (флот запускается, потоки открываются) и заканчивают за 5 с до конца прогона
  dur_s="$(dur_sec "${DURATION}")"
  start_at=$(( $(date +%s) + 5 ))
  deadline=$(( $(date +%s) + dur_s - 5 ))
  workers=""
  for i in $(seq 1 "${CREATE_WORKERS}"); do
    ( while [ "$(date +%s)" -lt "${start_at}" ]; do sleep 1; done; create_worker "${label}" "${i}" "${deadline}" ) &
    workers="${workers} $!"
  done
  summary="$("${COMPOSE[@]}" --profile emulator run --rm -T --no-deps \
    -e EMULATOR_MODE="${mode}" -e EMULATOR_ROUTERS="${ROUTERS}" -e EMULATOR_POLL_INTERVAL="${POLL_INTERVAL}" -e EMULATOR_FAILURE_RATE=0 -e EMULATOR_SILENT_RATE=0 \
    -e EMULATOR_LOAD_DURATION="${DURATION}" -e EMULATOR_LOAD_SCRAPE_URLS="${urls}" router-emulator load 2>"${OUT}/emulator-${label}.log")" \
    || fail "эмулятор load завершился с ошибкой (${label}): ${OUT}/emulator-${label}.log"
  for i in ${workers}; do wait "${i}" 2>/dev/null || true; done
  echo "${summary}" | tee "${OUT}/summary-${label}.txt"
  echo "created=$(wc -l < "${OUT}/created-${label}.txt" | tr -d ' ') errors=$( [ -f "${OUT}/create-errors-${label}.log" ] && grep -c . "${OUT}/create-errors-${label}.log" || echo 0 )" \
    | tee -a "${OUT}/summary-${label}.txt"

  psql_commands "SELECT 'db_calls_total', COALESCE(sum(calls),0), round(COALESCE(sum(total_exec_time),0)::numeric,1) FROM pg_stat_statements WHERE query ILIKE '%router_commands%' AND query NOT ILIKE '%pg_stat_statements%';" \
    | tee "${OUT}/db-${label}.txt"
  psql_commands "SELECT calls, round(total_exec_time::numeric,1), round(mean_exec_time::numeric,3), left(regexp_replace(query, '\s+', ' ', 'g'), 70) FROM pg_stat_statements WHERE query ILIKE '%router_commands%' AND query NOT ILIKE '%pg_stat_statements%' ORDER BY calls DESC LIMIT 5;" \
    | tee -a "${OUT}/db-${label}.txt"
  if [ "${mode}" = "watch" ]; then
    watch_deliveries "${urls}" | tee "${OUT}/watch-deliveries.txt"
  fi
}

if [ "${COMPARE_WATCH}" = "yes" ]; then
  RUN_ID="$(date +%s)-${RANDOM}"
  fetch_token   # читает .env через compose (env_dump), токен — в TOKEN
  EMU_PREFIX="$(env_value EMULATOR_ROUTER_PREFIX)"
  GRPC_PORT="$(env_value ROUTER_MANAGER_GRPC_PORT)"
  [ -n "${EMU_PREFIX}" ] && [ -n "${GRPC_PORT}" ] || fail "в .env не заданы EMULATOR_ROUTER_PREFIX или ROUTER_MANAGER_GRPC_PORT"
  run_delivery poll
  run_delivery watch
fi

# Возврат к значениям .env
"${COMPOSE[@]}" up -d --no-deps --force-recreate router-manager >/dev/null 2>&1 || true
say "готово; результаты: ${OUT}"
