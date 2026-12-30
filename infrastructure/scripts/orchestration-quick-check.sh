#!/bin/sh
# Сквозная проверка публичного API на заранее поднятом одноразовом стенде.
set -eu

fail() { printf 'FAIL: %s\n' "$1" >&2; exit 1; }

: "${API_ORCHESTRATOR_ORIGIN:?set API_ORCHESTRATOR_ORIGIN from .env.example}"
: "${KEYCLOAK_TEST_READER_USERNAME:?set KEYCLOAK_TEST_READER_USERNAME from .env.example}"
: "${KEYCLOAK_TEST_READER_PASSWORD:?set KEYCLOAK_TEST_READER_PASSWORD explicitly}"
: "${KEYCLOAK_TEST_UPDATER_USERNAME:?set KEYCLOAK_TEST_UPDATER_USERNAME from .env.example}"
: "${KEYCLOAK_TEST_UPDATER_PASSWORD:?set KEYCLOAK_TEST_UPDATER_PASSWORD explicitly}"
: "${ORCH_SMOKE_DEVICE_ID:?set a prepared device ID explicitly}"
: "${ORCH_SMOKE_TARGET_VERSION:?set target version explicitly}"
: "${ORCH_SMOKE_OTHER_VERSION:?set a distinct valid target version explicitly}"

case "$API_ORCHESTRATOR_ORIGIN" in https://*) ;; *) fail 'origin must be HTTPS' ;; esac
[ "$ORCH_SMOKE_TARGET_VERSION" != "$ORCH_SMOKE_OTHER_VERSION" ] || fail 'target versions must differ'
case "${COMPOSE_PROJECT_NAME:-}" in iot-smoke-*) ;; *) fail 'COMPOSE_PROJECT_NAME must be a unique iot-smoke-* project; refusing shared/default project' ;; esac

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
python3 "$script_dir/orchestration-quick-check.py"
