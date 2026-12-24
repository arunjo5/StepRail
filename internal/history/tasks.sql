-- The migration transaction already holds the trigger DDL lock on
-- workflow_events. No append can fall between the backfill and installation.
DO $migration$
BEGIN
    IF to_regclass('workflow_tasks') IS NOT NULL THEN
        RETURN;
    END IF;

    CREATE TABLE workflow_tasks (
        workflow_id text PRIMARY KEY,
        seq bigint NOT NULL CHECK (seq > 0),
        name text NOT NULL, -- empty for a workflow decision
        worker_id text,
        attempt bigint NOT NULL DEFAULT 0 CHECK (attempt >= 0),
        available_at timestamptz NOT NULL,
        CHECK ((attempt = 0) = (worker_id IS NULL))
    );
    CREATE INDEX workflow_tasks_ready ON workflow_tasks (name, available_at, workflow_id);

    -- Pick the tail before excluding terminal workflows. Filtering first
    -- would resurrect the last activity of a completed workflow.
    INSERT INTO workflow_tasks (workflow_id, seq, name, available_at)
    SELECT workflow_id, seq, CASE WHEN kind = 'ActivityScheduled' THEN name ELSE '' END, recorded_at
    FROM (
        SELECT DISTINCT ON (workflow_id) workflow_id, seq, kind, name, recorded_at
        FROM workflow_events ORDER BY workflow_id, seq DESC
    ) AS tail
    WHERE kind NOT IN ('WorkflowCompleted', 'WorkflowFailed');
END;
$migration$;

CREATE OR REPLACE FUNCTION project_workflow_task() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.kind IN ('WorkflowCompleted', 'WorkflowFailed') THEN
        DELETE FROM workflow_tasks WHERE workflow_id = NEW.workflow_id;
    ELSE
        INSERT INTO workflow_tasks (workflow_id, seq, name, available_at)
        VALUES (NEW.workflow_id, NEW.seq,
                CASE WHEN NEW.kind = 'ActivityScheduled' THEN NEW.name ELSE '' END, NEW.recorded_at)
        ON CONFLICT (workflow_id) DO UPDATE
        SET seq = EXCLUDED.seq, name = EXCLUDED.name, available_at = EXCLUDED.available_at,
            worker_id = NULL, attempt = 0;
    END IF;
    RETURN NULL;
END;
$$;

CREATE OR REPLACE TRIGGER project_workflow_task
    AFTER INSERT ON workflow_events
    FOR EACH ROW EXECUTE FUNCTION project_workflow_task();
