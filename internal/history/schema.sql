CREATE TABLE IF NOT EXISTS workflow_events (
    workflow_id text NOT NULL CHECK (btrim(workflow_id) <> ''),
    seq bigint NOT NULL CHECK (seq > 0),
    kind text NOT NULL CHECK (kind IN (
        'WorkflowStarted', 'ActivityScheduled', 'ActivityCompleted',
        'ActivityFailed', 'WorkflowCompleted', 'WorkflowFailed'
    )),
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

CREATE OR REPLACE FUNCTION reject_history_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'workflow history is append-only' USING ERRCODE = '55000';
END;
$$;

CREATE OR REPLACE TRIGGER immutable_history
    BEFORE UPDATE OR DELETE OR TRUNCATE ON workflow_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_history_mutation();
