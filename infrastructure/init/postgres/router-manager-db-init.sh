#!/bin/sh
# Одноразовая задача router-manager-db-init (образ postgres, sh без bash; research.md R22, ADR-0026).
# Готовит базу и роль сервиса router-manager на общем PostgreSQL; идемпотентна при любом состоянии тома:
#   1. роль ${ROUTER_MANAGER_DB_USER}: LOGIN без прав суперпользователя, создаётся при отсутствии;
#      пароль ${ROUTER_MANAGER_DB_PASSWORD} задаётся на каждом запуске (ALTER ROLE);
#   2. база ${ROUTER_MANAGER_DB_NAME}: создаётся при отсутствии;
#   3. право CONNECT на базу для роли.
# Пароли не попадают в командную строку и в вывод: psql читает их из окружения (\getenv, PostgreSQL 15+),
# идентификаторы и литералы экранирует format() с %I и %L.
set -eu

: "${POSTGRES_HOST:?POSTGRES_HOST не задан}"
: "${POSTGRES_PORT:?POSTGRES_PORT не задан}"
: "${POSTGRES_USER:?POSTGRES_USER не задан}"
: "${POSTGRES_PASSWORD:?POSTGRES_PASSWORD не задан}"
: "${POSTGRES_DB:?POSTGRES_DB не задан}"
: "${ROUTER_MANAGER_DB_NAME:?ROUTER_MANAGER_DB_NAME не задан}"
: "${ROUTER_MANAGER_DB_USER:?ROUTER_MANAGER_DB_USER не задан}"
: "${ROUTER_MANAGER_DB_PASSWORD:?ROUTER_MANAGER_DB_PASSWORD не задан}"

export PGPASSWORD="${POSTGRES_PASSWORD}"

echo "==> ${POSTGRES_HOST}: роль ${ROUTER_MANAGER_DB_USER}, база ${ROUTER_MANAGER_DB_NAME}"
psql -h "${POSTGRES_HOST}" -p "${POSTGRES_PORT}" -U "${POSTGRES_USER}" -d "${POSTGRES_DB}" \
  -v ON_ERROR_STOP=1 -q <<'SQL'
\getenv db_name ROUTER_MANAGER_DB_NAME
\getenv role_name ROUTER_MANAGER_DB_USER
\getenv role_password ROUTER_MANAGER_DB_PASSWORD
SELECT format('CREATE ROLE %I WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD %L',
              :'role_name', :'role_password')
 WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'role_name') \gexec
SELECT format('ALTER ROLE %I WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD %L',
              :'role_name', :'role_password') \gexec
SELECT format('CREATE DATABASE %I', :'db_name')
 WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = :'db_name') \gexec
SELECT format('GRANT CONNECT ON DATABASE %I TO %I', :'db_name', :'role_name') \gexec
SQL

echo "==> готово"
