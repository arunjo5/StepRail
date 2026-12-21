package history

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

func TestBlockedWriterSurvivesOwnerCrash(t *testing.T) {
	s := integrationStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	const id = "crash-test"
	if err := s.Start(ctx, id, "payment", 1, json.RawMessage(`{}`)); err != nil {
		t.Fatal(err)
	}
	schedule := Event{Kind: ActivityScheduled, Name: "post", Payload: json.RawMessage(`{}`)}
	if err := s.Append(ctx, id, 1, schedule); err != nil {
		t.Fatal(err)
	}
	prefix := loadHistory(t, s, id)
	kill := pauseWriter(t, ctx, "mid_batch")
	batch := []Event{
		{Kind: ActivityFailed, ScheduledSeq: 2, Payload: json.RawMessage(`"declined"`)},
		{Kind: WorkflowFailed, Payload: json.RawMessage(`"rejected"`)},
	}
	done := make(chan error, 1)
	go func() { done <- s.Append(ctx, id, 2, batch...) }()

	// Only these two writers hold RowExclusiveLock on this test's table.
	// Wait for PostgreSQL to confirm that one is blocking the other.
	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()
	var blocked bool
	for !blocked {
		select {
		case err := <-done:
			t.Fatalf("competing append returned before the kill: %v", err)
		case <-ctx.Done():
			t.Fatalf("waiting for competing writer to block: %v", ctx.Err())
		case <-poll.C:
			err := s.pool.QueryRow(ctx, `
				SELECT EXISTS (
					SELECT FROM pg_locks waiter JOIN pg_locks holder USING (database, relation, mode)
					WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database())
					  AND relation = 'workflow_events'::regclass AND mode = 'RowExclusiveLock'
					  AND holder.pid = ANY(pg_blocking_pids(waiter.pid))
				)`).Scan(&blocked)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if got, err := s.Load(ctx, id); err != nil || !reflect.DeepEqual(got, prefix) {
		t.Fatalf("reader during contention: history=%+v err=%v", got, err)
	}
	kill()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("competing append after the kill: %v", err)
		}
	case <-ctx.Done():
		t.Fatalf("writer remained blocked after the kill: %v", ctx.Err())
	}
	got := loadHistory(t, s, id)
	if got.Status != Failed || got.LastSeq() != 4 || !reflect.DeepEqual(got.Events[:2], prefix.Events) ||
		!reflect.DeepEqual(got.Events[2].Event, batch[0]) || !reflect.DeepEqual(got.Events[3].Event, batch[1]) {
		t.Fatalf("expected only the surviving writer's batch after the prefix: %+v", got)
	}
}
