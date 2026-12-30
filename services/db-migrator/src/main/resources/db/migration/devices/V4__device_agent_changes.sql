ALTER TABLE devices
    ADD COLUMN IF NOT EXISTS desired_agent_version TEXT,
    ADD COLUMN IF NOT EXISTS last_agent_operation_id TEXT;

-- При восстановлении прежняя желаемая версия может быть NULL.
CREATE TABLE IF NOT EXISTS device_agent_changes (
    device_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    old_version TEXT,
    new_version TEXT,
    router_id TEXT,
    result TEXT NOT NULL CHECK (result IN ('APPLIED', 'REJECTED')),
    reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (device_id, step_id)
);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'device_reader') THEN
        GRANT SELECT ON device_agent_changes TO device_reader;
    END IF;
END $$;
