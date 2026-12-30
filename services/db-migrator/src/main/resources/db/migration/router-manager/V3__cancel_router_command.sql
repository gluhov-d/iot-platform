-- T015: отмена возможна только до выдачи; переход конкурирует атомарно с NEW -> SENT.
ALTER TABLE router_commands
    DROP CONSTRAINT router_commands_status_check;

ALTER TABLE router_commands
    ADD CONSTRAINT router_commands_status_check
        CHECK (status IN ('NEW', 'SENT', 'SUCCESS', 'FAILED', 'CANCELLED'));

ALTER TABLE router_commands
    ADD CONSTRAINT router_commands_cancelled_state_ck
        CHECK (status <> 'CANCELLED' OR (sent_at IS NULL AND finished_at IS NOT NULL));

-- CANCELLED исключается из индекса ожидающих команд условием status = 'NEW'.
