package history

import (
	"testing"
	"time"

	"execengine/internal/testdb"
)

// Upgrade an in-flight execution from the pre-timer schema. The first
// schedule must keep its live lease and have no retroactive deadline.
func TestTimingUpgrade(t *testing.T) {
	ctx := t.Context()
	s := New(testdb.Pool(t))
	_, err := s.pool.Exec(ctx, `
		CREATE TABLE workflow_events (
		    workflow_id text, seq bigint, kind text NOT NULL CHECK (kind IN (
		        'WorkflowStarted','ActivityScheduled','ActivityCompleted',
		        'ActivityFailed','WorkflowCompleted','WorkflowFailed')),
		    name text NOT NULL DEFAULT '', version bigint NOT NULL DEFAULT 0,
		    scheduled_seq bigint NOT NULL DEFAULT 0, payload json NOT NULL,
		    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(), PRIMARY KEY (workflow_id,seq)
		);
		CREATE TABLE workflow_tasks (
		    workflow_id text PRIMARY KEY, seq bigint NOT NULL, name text NOT NULL,
		    worker_id text, attempt bigint NOT NULL DEFAULT 0, available_at timestamptz NOT NULL
		);
		INSERT INTO workflow_events (workflow_id,seq,kind,name,version,payload) VALUES
		    ('live',1,'WorkflowStarted','payment',1,'2500'),
		    ('live',2,'ActivityScheduled','authorize',0,'2500');
		INSERT INTO workflow_tasks VALUES ('live',2,'authorize','w',3,clock_timestamp()+interval '1 hour');`)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if h := loadHistory(t, s, "live"); h.Status != Waiting || h.Events[1].Options != (ActivityOptions{}) {
		t.Fatalf("upgrade changed the pending activity: %+v", h)
	}
	lease := Lease{WorkflowID: "live", Seq: 2, WorkerID: "w", Attempt: 3}
	if err := s.Finish(ctx, lease, Event{Kind: ActivityCompleted, ScheduledSeq: 2, Payload: []byte(`"ok"`)}); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ctx, "live", 3, Event{Kind: TimerStarted, Delay: time.Hour, Payload: []byte("null")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	h := loadHistory(t, s, "live")
	var deadline time.Time
	if err := s.pool.QueryRow(ctx, "SELECT deadline FROM workflow_tasks WHERE workflow_id='live'").Scan(&deadline); err != nil {
		t.Fatal(err)
	}
	if h.Status != Sleeping || !deadline.Equal(h.Events[3].RecordedAt.Add(time.Hour)) {
		t.Fatalf("startup reset the deadline: %v, history %+v", deadline, h)
	}
}
