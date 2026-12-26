CREATE TABLE IF NOT EXISTS workflow_events (
    workflow_id text NOT NULL CHECK (btrim(workflow_id) <> ''),
    seq bigint NOT NULL CHECK (seq > 0),
    kind text NOT NULL,
    name text NOT NULL DEFAULT '',
    version bigint NOT NULL DEFAULT 0,
    scheduled_seq bigint NOT NULL DEFAULT 0,
    payload json NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),

    PRIMARY KEY (workflow_id, seq),
    CHECK ((seq = 1) = (kind = 'WorkflowStarted')),
    -- The first event has no predecessor. Every other event must extend
    -- this workflow's own history, including within a multi-event append.
    prev_seq bigint GENERATED ALWAYS AS (nullif(seq - 1, 0)) STORED,
    FOREIGN KEY (workflow_id, prev_seq) REFERENCES workflow_events (workflow_id, seq)
);

-- Existing histories used an inline kind check. Use the same migration
-- for fresh installations and upgrades. Defaults preserve old commands.
DO $migration$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid = 'workflow_events'::regclass
                   AND attname = 'delay_ms' AND NOT attisdropped) THEN
        ALTER TABLE workflow_events
            DROP CONSTRAINT IF EXISTS workflow_events_kind_check,
            ADD CONSTRAINT workflow_events_kind_check CHECK (kind IN (
                'WorkflowStarted', 'ActivityScheduled', 'ActivityCompleted',
                'ActivityFailed', 'ActivityTimedOut', 'TimerStarted',
                'TimerFired', 'WorkflowCompleted', 'WorkflowFailed'
            )),
            ADD COLUMN delay_ms bigint NOT NULL DEFAULT 0,
            ADD COLUMN timeout_ms bigint NOT NULL DEFAULT 0,
            ADD COLUMN max_attempts bigint NOT NULL DEFAULT 0,
            ADD COLUMN initial_backoff_ms bigint NOT NULL DEFAULT 0,
            ADD COLUMN max_backoff_ms bigint NOT NULL DEFAULT 0,
            ADD COLUMN first_scheduled_seq bigint NOT NULL DEFAULT 0,
            ADD CHECK ((kind = 'TimerStarted') = (delay_ms > 0) AND delay_ms >= 0),
            ADD CHECK (timeout_ms >= 0 AND (timeout_ms = 0 OR kind = 'ActivityScheduled')),
            ADD CHECK (first_scheduled_seq = 0 OR
                       (kind = 'ActivityScheduled' AND first_scheduled_seq BETWEEN 2 AND seq - 1));
    END IF;
END;
$migration$;

CREATE OR REPLACE FUNCTION reject_history_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'workflow history is append-only' USING ERRCODE = '55000';
END;
$$;

CREATE OR REPLACE TRIGGER immutable_history
    BEFORE UPDATE OR DELETE OR TRUNCATE ON workflow_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_history_mutation();
