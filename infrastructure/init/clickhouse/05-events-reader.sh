#!/bin/bash
# Отдельная учётка event-service: только чтение device_events.
# CLICKHOUSE_INIT может выполнять этот файл и на первом старте, и повторно;
# отсутствие специальных переменных означает, что запуск идёт из entrypoint-а.
set -euo pipefail

if [[ -z "${EVENTS_CLICKHOUSE_USERNAME:-}" && -z "${EVENTS_CLICKHOUSE_PASSWORD:-}" ]]; then
  echo '===> ClickHouse: EVENTS_CLICKHOUSE_* не заданы; создание events-reader пропущено'
  exit 0
fi

: "${EVENTS_CLICKHOUSE_USERNAME:?EVENTS_CLICKHOUSE_USERNAME не задан}"
: "${EVENTS_CLICKHOUSE_PASSWORD:?EVENTS_CLICKHOUSE_PASSWORD не задан}"

# Имя используется как SQL-идентификатор; ограничиваем его безопасным набором.
if [[ ! "$EVENTS_CLICKHOUSE_USERNAME" =~ ^[a-zA-Z_][a-zA-Z0-9_]{0,127}$ ]]; then
  echo 'ERROR: EVENTS_CLICKHOUSE_USERNAME имеет недопустимый формат' >&2
  exit 1
fi
if [[ "$EVENTS_CLICKHOUSE_USERNAME" == "${CLICKHOUSE_USER:-default}" ]]; then
  echo 'ERROR: events-reader не может совпадать с основным ClickHouse-пользователем' >&2
  exit 1
fi

DB="${CLICKHOUSE_DB:-iot_platform}"
if [[ ! "$DB" =~ ^[a-zA-Z_][a-zA-Z0-9_]{0,127}$ ]]; then
  echo 'ERROR: CLICKHOUSE_DB имеет недопустимый формат' >&2
  exit 1
fi

# Пароль не передаётся в argv, окружении clickhouse-client, логе или SQL:
# sha256_hash принимает уже вычисленный SHA-256. В stdin SQL попадает только hash.
PASSWORD_HASH="$(printf '%s' "$EVENTS_CLICKHOUSE_PASSWORD" | sha256sum | cut -d ' ' -f 1)"
unset EVENTS_CLICKHOUSE_PASSWORD

ch() {
  clickhouse-client --host "${CLICKHOUSE_HOST:-127.0.0.1}" \
    --user "${CLICKHOUSE_USER:-default}" "$@"
}

printf '===> ClickHouse: настройка учётки %s с доступом только к %s.device_events\n' \
  "$EVENTS_CLICKHOUSE_USERNAME" "$DB"

ch --multiquery <<SQL
CREATE USER IF NOT EXISTS \`${EVENTS_CLICKHOUSE_USERNAME}\` IDENTIFIED WITH sha256_hash BY '${PASSWORD_HASH}';
GRANT SELECT ON \`${DB}\`.device_events TO \`${EVENTS_CLICKHOUSE_USERNAME}\`;
SQL

unset PASSWORD_HASH
