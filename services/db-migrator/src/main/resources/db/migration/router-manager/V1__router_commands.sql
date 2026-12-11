-- База router-manager (iot_commands): команды роутерам, outbox событий оповещения, резерв одноразовости подписи роутера.
-- Схема создаётся под владельцем базы (db-migrator, MIGRATION_SET=router-manager); роль приложения создаёт
-- одноразовая задача router-manager-db-init из ROUTER_MANAGER_DB_USER до миграций (research.md R22, ADR-0026).
-- Имя этой роли в GRANT подставляет db-migrator: плейсхолдер router_manager_role (FR-015), литерал здесь не задан.
-- IF NOT EXISTS: повторный запуск ничего не меняет.

-- Команда роутеру: жизненный цикл NEW -> SENT -> SUCCESS | FAILED (data-model.md)
CREATE TABLE IF NOT EXISTS router_commands (
    command_id     uuid        PRIMARY KEY,                 -- UUIDv7 из сервиса: упорядочен по времени
    router_id      text        NOT NULL,
    command_type   text        NOT NULL CHECK (command_type IN ('REBOOT', 'UPDATE_AGENT')),
    params         jsonb       NOT NULL DEFAULT '{}'::jsonb,
    request_id     text        NOT NULL,                    -- ключ идемпотентности вызывающего, обязателен (ADR-0027)
    status         text        NOT NULL CHECK (status IN ('NEW', 'SENT', 'SUCCESS', 'FAILED')),
    failure_reason text        NULL CHECK (failure_reason IN ('ROUTER_FAILED', 'TIMEOUT')),
    result_message text        NULL,                        -- текст роутера, до 1024 символов
    created_by     text        NOT NULL,                    -- client_id сервисного токена
    created_at     timestamptz NOT NULL DEFAULT now(),
    sent_at        timestamptz NULL,
    finished_at    timestamptz NULL,
    CONSTRAINT router_commands_request_uq UNIQUE (router_id, request_id),
    CONSTRAINT router_commands_failed_reason_ck CHECK ((status = 'FAILED') = (failure_reason IS NOT NULL))
);

-- Выдача: самая старая NEW роутера (частичный индекс — только ожидающие)
CREATE INDEX IF NOT EXISTS router_commands_new_ix ON router_commands (router_id, created_at, command_id) WHERE status = 'NEW';
-- Проход зависших: SENT по времени выдачи
CREATE INDEX IF NOT EXISTS router_commands_sent_ix ON router_commands (sent_at) WHERE status = 'SENT';

GRANT SELECT, INSERT, UPDATE ON router_commands TO "${router_manager_role}";

-- Outbox событий для оповещения (ADR-0025): строка вставляется в одном выражении со сменой статуса
CREATE TABLE IF NOT EXISTS router_command_events (
    event_id     uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    command_id   uuid        NOT NULL REFERENCES router_commands (command_id),
    event_type   text        NOT NULL CHECK (event_type IN ('COMMAND_STUCK')),
    payload      jsonb       NOT NULL,                      -- router_id, command_type, sent_at
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz NULL,                          -- строка лога записана
    CONSTRAINT router_command_events_uq UNIQUE (command_id, event_type)
);
CREATE INDEX IF NOT EXISTS router_command_events_pending_ix ON router_command_events (created_at) WHERE published_at IS NULL;
GRANT SELECT, INSERT, UPDATE ON router_command_events TO "${router_manager_role}";

-- Резервная проверка одноразовости подписи роутера, когда Redis недоступен (ADR-0023)
CREATE TABLE IF NOT EXISTS router_auth_replay (
    router_id  text        NOT NULL,
    sig_hash   bytea       NOT NULL,                        -- SHA-256 подписи
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (router_id, sig_hash)
);
CREATE INDEX IF NOT EXISTS router_auth_replay_expires_ix ON router_auth_replay (expires_at);
GRANT SELECT, INSERT, UPDATE, DELETE ON router_auth_replay TO "${router_manager_role}";
