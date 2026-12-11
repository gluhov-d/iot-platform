-- Общая для экземпляров отметка режима PostgreSQL проверки одноразовости подписи роутера (ADR-0023, research.md R27).
-- Одна строка (id = 1): режим включён, пока pg_until позже now(). Время — часы PostgreSQL, общие для всех экземпляров.
-- Имя роли приложения подставляет db-migrator (плейсхолдер router_manager_role, ADR-0026).
-- IF NOT EXISTS: повторный запуск ничего не меняет.

CREATE TABLE IF NOT EXISTS router_auth_replay_mode (
    id       smallint    PRIMARY KEY CHECK (id = 1),
    pg_until timestamptz NOT NULL                            -- режим PostgreSQL включён до этого момента
);

GRANT SELECT, INSERT, UPDATE ON router_auth_replay_mode TO "${router_manager_role}";
