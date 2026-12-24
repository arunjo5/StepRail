package history

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"execengine/internal/testdb"
)

func TestTaskMigration(t *testing.T) {
	ctx := t.Context()
	s := New(testdb.Pool(t))
	// Simulate an upgrade from the event-only schema.
	if _, err := s.pool.Exec(ctx, schema); err != nil {
		t.Fatal(err)
	}
	input := json.RawMessage(` { "cents": 9007199254740993 } `)
	for _, id := range []string{"live", "waiting", "closed"} {
		if err := s.Start(ctx, id, "payment", 1, input); err != nil {
			t.Fatal(err)
		}
	}
	schedule := Event{Kind: ActivityScheduled, Name: "post", Payload: input}
	if err := s.Append(ctx, "waiting", 1, schedule); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ctx, "closed", 1, Event{Kind: WorkflowCompleted, Payload: input}); err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	d, err := s.ClaimDecision(ctx, "coordinator", time.Minute)
	if err != nil || d == nil || d.WorkflowID != "live" || d.Seq != 1 || d.Name != "" || d.Input != nil {
		t.Fatalf("decision after upgrade: %+v, %v", d, err)
	}
	for _, names := range [][]string{nil, {"refund"}} {
		if task, err := s.ClaimActivity(ctx, "worker", names, time.Minute); err != nil || task != nil {
			t.Fatalf("claimed with unsupported names %v: %+v, %v", names, task, err)
		}
	}
	a, err := s.ClaimActivity(ctx, "worker", []string{"post", "refund"}, time.Minute)
	if err != nil || a == nil || a.WorkflowID != "waiting" || a.Seq != 2 || a.Name != "post" || string(a.Input) != string(input) {
		t.Fatalf("activity after upgrade: %+v, %v", a, err)
	}
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, task := range []*Task{d, a} {
		if err := s.Renew(ctx, task.Lease, time.Minute); err != nil {
			t.Fatalf("migration invalidated lease %+v: %v", task.Lease, err)
		}
	}
	if task, err := s.ClaimDecision(ctx, "other", time.Minute); err != nil || task != nil {
		t.Fatalf("resurrected work after upgrade: %+v, %v", task, err)
	}
}

func TestLeaseFencing(t *testing.T) {
	s := integrationStore(t)
	ctx := t.Context()
	if err := s.Start(ctx, "id", "payment", 1, json.RawMessage("125")); err != nil {
		t.Fatal(err)
	}
	claim := func(seq int64) Lease {
		t.Helper()
		task, err := s.ClaimDecision(ctx, "node", time.Minute)
		if err != nil || task == nil || task.Lease != (Lease{"id", seq, "node", 1}) {
			t.Fatalf("decision at %d: %+v, %v", seq, task, err)
		}
		return task.Lease
	}
	decision := claim(1)
	schedule := Event{Kind: ActivityScheduled, Name: "post", Payload: json.RawMessage("125")}
	if err := s.Finish(ctx, decision, schedule); err != nil {
		t.Fatal(err)
	}
	activity, err := s.ClaimActivity(ctx, "node", []string{"post"}, time.Minute)
	if err != nil || activity == nil || activity.Lease != (Lease{"id", 2, "node", 1}) {
		t.Fatalf("first claim: %+v, %v", activity, err)
	}
	if err := s.Finish(ctx, activity.Lease, schedule); !errors.Is(err, ErrTransition) {
		t.Fatalf("activity scheduled another activity: %v", err)
	}
	outcome := Event{Kind: ActivityFailed, ScheduledSeq: 2, Payload: json.RawMessage(`"declined"`)}
	assertLost := func(l Lease) {
		t.Helper()
		if err := s.Renew(ctx, l, time.Minute); !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("renew stale lease %+v: %v", l, err)
		}
		if err := s.Finish(ctx, l, outcome); !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("finish stale lease %+v: %v", l, err)
		}
	}
	assertLost(decision)
	assertLost(Lease{"id", 2, "other", 1})
	if err := s.Renew(ctx, activity.Lease, time.Hour); err != nil {
		t.Fatal(err)
	}
	// Verify the extension, then advance the deadline into the past without sleeping.
	tag, err := s.pool.Exec(ctx, `
		UPDATE workflow_tasks SET available_at = clock_timestamp() - interval '1 second'
		WHERE workflow_id = 'id' AND available_at > clock_timestamp() + interval '59 minutes'`)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("expected an extended deadline: %v, %v", tag, err)
	}
	assertLost(activity.Lease)
	retry, err := s.ClaimActivity(ctx, "node", []string{"post"}, time.Minute)
	if err != nil || retry == nil || retry.Lease != (Lease{"id", 2, "node", 2}) {
		t.Fatalf("same worker reclaim: %+v, %v", retry, err)
	}
	assertLost(activity.Lease)
	if err := s.Finish(ctx, retry.Lease, outcome); err != nil {
		t.Fatal(err)
	}
	last := claim(3)
	if err := s.Finish(ctx, last, Event{Kind: WorkflowFailed, Payload: outcome.Payload}); err != nil {
		t.Fatal(err)
	}
	assertLost(last)
	if h := loadHistory(t, s, "id"); h.Status != Failed || h.LastSeq() != 4 {
		t.Fatalf("unexpected history: %+v", h)
	}
}

func TestClaimSkipsLockedTask(t *testing.T) {
	s := integrationStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, id := range []string{"a", "b"} {
		if err := s.Start(ctx, id, "payment", 1, json.RawMessage("125")); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SELECT FROM workflow_tasks WHERE workflow_id = 'a' FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	task, err := s.ClaimDecision(ctx, "node", time.Minute)
	if err != nil || task == nil || task.WorkflowID != "b" {
		t.Fatalf("blocked task prevented independent work: %+v, %v", task, err)
	}
	if task, err := s.ClaimDecision(ctx, "other", time.Minute); err != nil || task != nil {
		t.Fatalf("claimed locked or leased work: %+v, %v", task, err)
	}
}
