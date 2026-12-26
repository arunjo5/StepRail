-- Deadline is fixed by the original recorded_at. It is independent of
-- the delivery lease, which can be renewed many times or never acquired.
CREATE OR REPLACE FUNCTION workflow_deadline(e workflow_events) RETURNS timestamptz
LANGUAGE sql STABLE AS $$
    SELECT e.recorded_at + nullif(greatest(e.delay_ms, e.timeout_ms), 0) * interval '1 millisecond'
$$;

-- The migration transaction already holds the trigger DDL lock on
-- workflow_events. No append can fall between the backfill and installation.
DO $migration$
BEGIN
    IF to_regclass('workflow_tasks') IS NOT NULL THEN
        -- Even ADD COLUMN IF NOT EXISTS takes an exclusive lock. Avoid
        -- blocking a live coordinator on every subsequent startup.
        IF NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid = 'workflow_tasks'::regclass
                       AND attname = 'deadline' AND NOT attisdropped) THEN
            ALTER TABLE workflow_tasks ADD COLUMN deadline timestamptz;
        END IF;
        RETURN;
    END IF;

    CREATE TABLE workflow_tasks (
        workflow_id text PRIMARY KEY,
        seq bigint NOT NULL CHECK (seq > 0),
        name text NOT NULL, -- empty for decisions and timers
        worker_id text,
        attempt bigint NOT NULL DEFAULT 0 CHECK (attempt >= 0),
        available_at timestamptz NOT NULL,
        deadline timestamptz,
        CHECK ((attempt = 0) = (worker_id IS NULL))
    );
    CREATE INDEX workflow_tasks_ready ON workflow_tasks (name, available_at, workflow_id);

    -- Pick the tail before excluding terminal workflows. Filtering first
    -- would resurrect the last activity of a completed workflow.
    INSERT INTO workflow_tasks (workflow_id, seq, name, available_at, deadline)
    SELECT workflow_id, seq, CASE WHEN kind = 'ActivityScheduled' THEN name ELSE '' END,
           CASE WHEN kind = 'TimerStarted' THEN due ELSE recorded_at END, due
    FROM (
        SELECT DISTINCT ON (workflow_id) workflow_id, seq, kind, name, recorded_at, workflow_deadline(e) AS due
        FROM workflow_events e ORDER BY workflow_id, seq DESC
    ) AS tail
    WHERE kind NOT IN ('WorkflowCompleted', 'WorkflowFailed');
END;
$migration$;

CREATE INDEX IF NOT EXISTS workflow_tasks_deadlines ON workflow_tasks (deadline, workflow_id)
    WHERE deadline IS NOT NULL;

CREATE OR REPLACE FUNCTION project_workflow_task() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    due timestamptz;
BEGIN
    IF NEW.kind IN ('WorkflowCompleted', 'WorkflowFailed') THEN
        DELETE FROM workflow_tasks WHERE workflow_id = NEW.workflow_id;
    ELSE
        IF NEW.delay_ms > 0 OR NEW.timeout_ms > 0 THEN
            due := workflow_deadline(NEW);
        END IF;
        INSERT INTO workflow_tasks (workflow_id, seq, name, available_at, deadline)
        VALUES (NEW.workflow_id, NEW.seq,
                CASE WHEN NEW.kind = 'ActivityScheduled' THEN NEW.name ELSE '' END,
                CASE WHEN NEW.kind = 'TimerStarted' THEN due ELSE NEW.recorded_at END, due)
        ON CONFLICT (workflow_id) DO UPDATE
        SET seq = EXCLUDED.seq, name = EXCLUDED.name, available_at = EXCLUDED.available_at,
            deadline = EXCLUDED.deadline, worker_id = NULL, attempt = 0;
    END IF;
    RETURN NULL;
END;
$$;

CREATE OR REPLACE TRIGGER project_workflow_task
    AFTER INSERT ON workflow_events
    FOR EACH ROW EXECUTE FUNCTION project_workflow_task();
