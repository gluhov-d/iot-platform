#!/usr/bin/env bash
# Быстрая проверка поднятого стенда router-manager (FR-011, FR-017, FR-021): не замена интеграционным тестам.
#
# services/router-manager/scripts/quick-check.sh      (или make rm-quick-check)
#
# Запускается с хоста (нужны bash, curl, docker). Стенд поднят: make up, make rm-emulator-up.
#   1. оба экземпляра router-manager healthy;
#   2. сервисный токен Keycloak (client credentials, клиент router-manager-consumer) получен с хоста;
#   3. CreateCommand роутеру эмулятора (emu-router-N, по очереди до трёх попыток) → GetCommand: SUCCESS или
#      FAILED (ROUTER_FAILED). Молчащий роутер эмулятора команду не забирает и она остаётся NEW (не зависшая): попытка
#      пропускается. Ожидание итога: EMULATOR_POLL_INTERVAL + EMULATOR_EXEC_DELAY + запас 30 с на попытку;
#   4. «молчащий» для проверки роутер вне флота эмулятора (qc-silent-…): команда создана, подписанный PollCommand
#      (router-emulator sign, ADR-0023) выдаёт её — статус SENT; ответа нет. Через ROUTER_COMMAND_SENT_TIMEOUT
#      проход зависших переводит её в FAILED (TIMEOUT);
#   5. экземпляр оповещения RouterManagerCommandStuck с её command_id и состоянием Alerting в API Grafana
#      (/api/prometheus/grafana/api/v1/alerts);
#   6. вызов без токена → Unauthenticated.
#
# Срок зависшей команды (шаги 4-5) — SC-004: FAILED (TIMEOUT) и экземпляр оповещения не позже ROUTER_COMMAND_SENT_TIMEOUT + 60 с
#   от выдачи, один общий срок на оба шага (без запаса сверх спецификации). Состав: ROUTER_COMMAND_SENT_TIMEOUT + проход зависших
#   (ROUTER_STUCK_SCAN_INTERVAL) + публикация событий (ROUTER_EVENT_PUBLISH_INTERVAL) + доставка журнала Alloy → Loki + интервал правила Grafana.
#   Не укладывается — [FAIL]: это нарушение SC-004, а не повод увеличить срок. CHECK_SLACK (RM_CHECK_SLACK, 30 с) — только у шага 3.
#
# Секреты (клиента Keycloak, учётка Grafana) читаются из корневого .env через docker compose config --environment
# (как в scripts device-service) и не выводятся: ни в вывод, ни в командную строку (передаются через stdin curl).
# Токен передаётся в grpcurl заголовком командной строки контейнера короткого срока жизни; в вывод не попадает.
# Совместим с bash 3.2 (macOS): без declare -A, mapfile, readarray.
# Ошибка любого шага - [FAIL] с номером шага и код выхода 1. Все шаги - [OK] - код выхода 0.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
# Корневой .env передаётся явно: скрипт запускают из разных каталогов (make, вручную)
COMPOSE=(docker compose --env-file "${ROOT_DIR}/.env" -f "${ROOT_DIR}/infrastructure/docker-compose.yaml")
# Сеть стенда (name: iot-net в compose): grpcurl работает внутри неё, по имени сервиса
NET="iot-net"
GRPC_IMAGE="fullstorydev/grpcurl:v1.9.3"
EXPECTED_REPLICAS=2
CHECK_SLACK="${RM_CHECK_SLACK:-30}"
RUN_ID="$(date +%s)-${RANDOM}"
SILENT_ID="qc-silent-${RUN_ID}"
EMU_ATTEMPTS=3

step=0
ok()   { printf '  [OK]   %s\n' "$1"; }
fail() { printf '  [FAIL] step %d: %s\n' "${step}" "$1" >&2; exit 1; }
next() { step=$((step + 1)); printf '%d. %s\n' "${step}" "$1"; }

# Значение переменной из окружения, которое Compose подставил из .env (сам файл не читается и не печатается)
env_dump=""
env_value() { sed -n "s/^$1=//p" <<<"${env_dump}"; }
# Длительность из .env (5s, 60s, 1m, 100ms) в целые секунды; для миллисекунд - округление вверх до 1 с
to_sec() {
  case "$1" in
    *ms) echo 1 ;;
    *m)  echo $(( ${1%m} * 60 )) ;;
    *s)  echo "${1%s}" ;;
    *)   echo "$1" ;;
  esac
}

# Поле JSON вывода grpcurl (первое вхождение): field NAME < вывод
field() { sed -n "s/.*\"$1\": *\"\([^\"]*\)\".*/\1/p" | head -1; }

# Вызов метода router-manager через grpcurl в сети стенда. $1 - метод, $2 - тело JSON, дальше - заголовки "имя: значение".
# Печатает вывод grpcurl; код возврата - код grpcurl.
rpc() {
  local method="$1" body="$2"
  shift 2
  local args=(-plaintext -d "${body}")
  local h
  for h in "$@"; do args+=(-H "${h}"); done
  docker run --rm --network "${NET}" "${GRPC_IMAGE}" "${args[@]}" \
    "router-manager:${GRPC_PORT}" "${method}" < /dev/null 2>&1
}

ADMIN_SVC="iotplatform.router.v1.RouterAdminService"
AGENT_SVC="iotplatform.router.v1.RouterAgentService"

echo "==> router-manager: quick stand check (run ${RUN_ID})"

if [[ ! -f "${ROOT_DIR}/.env" ]]; then
  printf '  [FAIL] %s not found: cp .env.example .env\n' "${ROOT_DIR}/.env" >&2
  exit 1
fi
env_dump="$("${COMPOSE[@]}" config --environment < /dev/null)" || fail "docker compose config: не удалось прочитать .env"
GRPC_PORT="$(env_value ROUTER_MANAGER_GRPC_PORT)"
SENT_TIMEOUT="$(to_sec "$(env_value ROUTER_COMMAND_SENT_TIMEOUT)")"
SCAN_INTERVAL="$(to_sec "$(env_value ROUTER_STUCK_SCAN_INTERVAL)")"
EMU_POLL="$(to_sec "$(env_value EMULATOR_POLL_INTERVAL)")"
EMU_EXEC="$(to_sec "$(env_value EMULATOR_EXEC_DELAY)")"
EMU_PREFIX="$(env_value EMULATOR_ROUTER_PREFIX)"
[[ -n "${GRPC_PORT}" && -n "${SENT_TIMEOUT}" && -n "${SCAN_INTERVAL}" && -n "${EMU_PREFIX}" ]] \
  || fail "в .env не заданы ROUTER_MANAGER_GRPC_PORT, ROUTER_COMMAND_SENT_TIMEOUT, ROUTER_STUCK_SCAN_INTERVAL или EMULATOR_ROUTER_PREFIX"
STUCK_BUDGET=60          # SC-004: сверх ROUTER_COMMAND_SENT_TIMEOUT
STUCK_WAIT=$(( SENT_TIMEOUT + STUCK_BUDGET ))
EMU_WAIT=$(( EMU_POLL + EMU_EXEC + CHECK_SLACK ))

# ------------------------------------------------------------------------------
next "Both router-manager replicas are healthy"
states="$("${COMPOSE[@]}" ps --format '{{.Health}}' router-manager < /dev/null 2>/dev/null || true)"
healthy="$(printf '%s\n' "${states}" | grep -c '^healthy$' || true)"
[[ "${healthy}" == "${EXPECTED_REPLICAS}" ]] \
  || fail "healthy replicas: ${healthy}, expected ${EXPECTED_REPLICAS}; see docker compose ps router-manager"
ok "${healthy} replicas healthy"
for i in 1 2; do
  port="$("${COMPOSE[@]}" port --index "${i}" router-manager "${GRPC_PORT}" < /dev/null 2>/dev/null | sed -n '1s/.*:\([0-9][0-9]*\)$/\1/p')"
  echo "    replica ${i}: host gRPC port ${port:-нет}"
done

# ------------------------------------------------------------------------------
next "Service token from the host (client credentials, router-manager-consumer)"
secret="$(env_value ROUTER_MANAGER_CONSUMER_SECRET)"
realm="$(env_value KEYCLOAK_REALM)"
kc_port="$("${COMPOSE[@]}" port keycloak 8080 < /dev/null 2>/dev/null | sed -n '1s/.*:\([0-9][0-9]*\)$/\1/p')"
[[ -n "${secret}" && -n "${realm}" && -n "${kc_port}" ]] \
  || fail "ROUTER_MANAGER_CONSUMER_SECRET, KEYCLOAK_REALM или порт Keycloak не заданы"
# Параметры формы - через stdin (curl -K -): секрет не попадает в список процессов
token_response="$(curl -sS --max-time 10 -K - <<CFG 2>/dev/null || true
url = "http://localhost:${kc_port}/realms/${realm}/protocol/openid-connect/token"
data = "grant_type=client_credentials"
data = "client_id=router-manager-consumer"
data-urlencode = "client_secret=${secret}"
CFG
)"
TOKEN="$(sed -n 's/.*"access_token":"\([^"]*\)".*/\1/p' <<<"${token_response}")"
token_response=""
secret=""
[[ -n "${TOKEN}" ]] || fail "Keycloak не выдал токен (realm ${realm}, порт ${kc_port}; см. docker compose logs keycloak)"
AUTH="authorization: Bearer ${TOKEN}"
ok "token received"

# ------------------------------------------------------------------------------
next "CreateCommand to an emulator router, GetCommand reaches SUCCESS or FAILED (ROUTER_FAILED)"
emu_done=0
attempt=1
while [[ ${attempt} -le ${EMU_ATTEMPTS} && ${emu_done} -eq 0 ]]; do
  router="${EMU_PREFIX}${attempt}"
  req="qc-emu-${RUN_ID}-${attempt}"
  out="$(rpc "${ADMIN_SVC}/CreateCommand" \
    "{\"router_id\":\"${router}\",\"type\":\"COMMAND_TYPE_REBOOT\",\"request_id\":\"${req}\"}" "${AUTH}")" \
    || fail "CreateCommand: ${out}"
  cmd="$(printf '%s\n' "${out}" | field commandId)"
  [[ -n "${cmd}" ]] || fail "CreateCommand без command_id: ${out}"
  deadline=$(( $(date +%s) + EMU_WAIT ))
  status=""
  while [[ $(date +%s) -lt ${deadline} ]]; do
    out="$(rpc "${ADMIN_SVC}/GetCommand" "{\"command_id\":\"${cmd}\"}" "${AUTH}")" || fail "GetCommand: ${out}"
    status="$(printf '%s\n' "${out}" | field status)"
    case "${status}" in
      COMMAND_STATUS_SUCCESS|COMMAND_STATUS_FAILED) break ;;
    esac
    sleep 2
  done
  case "${status}" in
    COMMAND_STATUS_SUCCESS)
      ok "${router}: command ${cmd} SUCCESS"
      emu_done=1 ;;
    COMMAND_STATUS_FAILED)
      reason="$(printf '%s\n' "${out}" | field failureReason)"
      if [[ "${reason}" == "FAILURE_REASON_ROUTER_FAILED" ]]; then
        ok "${router}: command ${cmd} FAILED (ROUTER_FAILED): отказ эмулятора учтён, ответ роутера принят"
        emu_done=1
      else
        echo "    ${router}: command ${cmd} FAILED (${reason}), следующая попытка"
      fi ;;
    *)
      echo "    ${router}: command ${cmd} без итога за ${EMU_WAIT} с (молчащий роутер эмулятора?), следующая попытка" ;;
  esac
  attempt=$((attempt + 1))
done
[[ ${emu_done} -eq 1 ]] || fail "ни один из роутеров ${EMU_PREFIX}1..${EMU_ATTEMPTS} не дал итога SUCCESS или ROUTER_FAILED; см. docker compose logs router-emulator"

# ------------------------------------------------------------------------------
next "Silent router: CreateCommand, signed PollCommand takes it (SENT), no report"
out="$(rpc "${ADMIN_SVC}/CreateCommand" \
  "{\"router_id\":\"${SILENT_ID}\",\"type\":\"COMMAND_TYPE_REBOOT\",\"request_id\":\"qc-silent-${RUN_ID}\"}" "${AUTH}")" \
  || fail "CreateCommand (молчащий роутер): ${out}"
SILENT_CMD="$(printf '%s\n' "${out}" | field commandId)"
[[ -n "${SILENT_CMD}" ]] || fail "CreateCommand (молчащий роутер) без command_id: ${out}"
# Подписанный опрос: router-emulator sign печатает строки -H 'имя: значение' с новым nonce (ADR-0023)
signed="$("${COMPOSE[@]}" --profile emulator run --rm -T --no-deps router-emulator sign "${SILENT_ID}" PollCommand < /dev/null 2>/dev/null \
  | sed -n "s/^-H '\(.*\)'\$/\1/p")"
[[ -n "${signed}" ]] || fail "router-emulator sign не вернул заголовки подписи (образ router-emulator собран? make rm-emulator-up)"
sign_args=()
while IFS= read -r line; do
  [[ -n "${line}" ]] && sign_args+=("${line}")
done <<<"${signed}"
SENT_AT="$(date +%s)"   # отсчёт срока SC-004 — до выдачи: sent_at на сервере ставится в PollCommand
out="$(rpc "${AGENT_SVC}/PollCommand" "{}" "${sign_args[@]}")" || fail "PollCommand (молчащий роутер): ${out}"
polled="$(printf '%s\n' "${out}" | field commandId)"
[[ "${polled}" == "${SILENT_CMD}" ]] || fail "PollCommand выдал ${polled:-ничего}, ожидалась ${SILENT_CMD}: ${out}"
out="$(rpc "${ADMIN_SVC}/GetCommand" "{\"command_id\":\"${SILENT_CMD}\"}" "${AUTH}")" || fail "GetCommand: ${out}"
[[ "$(printf '%s\n' "${out}" | field status)" == "COMMAND_STATUS_SENT" ]] \
  || fail "после выдачи статус не SENT: ${out}"
ok "command ${SILENT_CMD} выдана молчащему роутеру ${SILENT_ID}: SENT, ответа не будет"
STUCK_DEADLINE=$(( SENT_AT + STUCK_WAIT ))   # общий срок шагов 5 и 6 (SC-004)

# ------------------------------------------------------------------------------
next "Stuck command becomes FAILED (TIMEOUT) within ${STUCK_WAIT} s"
deadline=${STUCK_DEADLINE}
status=""; reason=""
while [[ $(date +%s) -lt ${deadline} ]]; do
  out="$(rpc "${ADMIN_SVC}/GetCommand" "{\"command_id\":\"${SILENT_CMD}\"}" "${AUTH}")" || fail "GetCommand: ${out}"
  status="$(printf '%s\n' "${out}" | field status)"
  reason="$(printf '%s\n' "${out}" | field failureReason)"
  [[ "${status}" == "COMMAND_STATUS_FAILED" ]] && break
  sleep 2
done
[[ "${status}" == "COMMAND_STATUS_FAILED" && "${reason}" == "FAILURE_REASON_TIMEOUT" ]] \
  || fail "команда ${SILENT_CMD} за ${STUCK_WAIT} с: статус ${status:-нет}, причина ${reason:-нет} (ожидалось FAILED, TIMEOUT); см. ROUTER_COMMAND_SENT_TIMEOUT и docker compose logs router-manager"
ok "${SILENT_CMD}: FAILED (TIMEOUT)"

# ------------------------------------------------------------------------------
next "Grafana shows an Alerting instance for ${SILENT_CMD} (RouterManagerCommandStuck) within the same ${STUCK_WAIT} s from issue (SC-004)"
gport="$("${COMPOSE[@]}" port grafana 3000 < /dev/null 2>/dev/null | sed -n '1s/.*:\([0-9][0-9]*\)$/\1/p')"
gadmin="$(env_value GRAFANA_ADMIN_USER)"
gpass="$(env_value GRAFANA_ADMIN_PASSWORD)"
[[ -n "${gport}" && -n "${gadmin}" && -n "${gpass}" ]] \
  || fail "порт Grafana или учётка GRAFANA_ADMIN_* не заданы (профиль observability поднят?)"
deadline=${STUCK_DEADLINE}
found=0
while [[ $(date +%s) -lt ${deadline} ]]; do
  # Учётка - через stdin (curl -K -), в командной строке её нет
  alerts="$(curl -sS --max-time 10 -K - "http://localhost:${gport}/api/prometheus/grafana/api/v1/alerts" 2>/dev/null <<CFG || true
user = "${gadmin}:${gpass}"
CFG
)"
  if grep -Eq "\"command_id\": ?\"${SILENT_CMD}\"" <<<"${alerts}" && grep -Eq '"state": ?"Alerting"' <<<"${alerts}"; then
    found=1
    break
  fi
  sleep 3
done
gpass=""
[[ ${found} -eq 1 ]] || fail "нет экземпляра Alerting с command_id ${SILENT_CMD} за ${STUCK_WAIT} с от выдачи (SC-004); см. провижининг alerting (Grafana: docker compose logs grafana)"
ok "оповещение RouterManagerCommandStuck с command_id ${SILENT_CMD}: Alerting"

# ------------------------------------------------------------------------------
next "Call without a token is rejected with Unauthenticated"
out="$(rpc "${ADMIN_SVC}/GetCommand" "{\"command_id\":\"${SILENT_CMD}\"}")" || true
if grep -q 'Code: Unauthenticated' <<<"${out}"; then
  ok "GetCommand без токена: Unauthenticated"
else
  fail "вызов без токена не отвергнут как Unauthenticated: ${out}"
fi

echo ""
echo "All checks passed"
