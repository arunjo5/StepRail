package history

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func scheduleDeadline(t *testing.T, s *Store, id string, schedule Event) {
	t.Helper()
	ctx := t.Context()
	if err := s.Start(ctx, id, "payment", 1, json.RawMessage("42")); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ctx, id, 1, schedule); err != nil {
		t.Fatal(err)
	}
	var exact bool
	err := s.pool.QueryRow(ctx, `
		SELECT deadline = recorded_at + $2::interval
		FROM workflow_tasks JOIN workflow_events USING (workflow_id, seq)
		WHERE workflow_id = $1`, id, max(schedule.Delay, schedule.Options.Timeout)).Scan(&exact)
	if err != nil || !exact {
		t.Fatalf("%s: deadline does not match the schedule time plus duration: %v", id, err)
	}
}

// Wait on the same clock that decides eligibility, without editing any leases.
func waitForDue(t *testing.T, ctx context.Context, s *Store, count int) {
	t.Helper()
	for {
		var due int
		err := s.pool.QueryRow(ctx, `SELECT count(*) FROM workflow_tasks WHERE deadline <= clock_timestamp()`).Scan(&due)
		if err != nil {
			t.Fatalf("waiting for %d due tasks: %v", count, err)
		}
		if due == count {
			return
		}
		if due > count {
			t.Fatalf("%d tasks due, want %d", due, count)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func checkDeadlineOutcome(t *testing.T, s *Store, id string, want Kind, after time.Duration) {
	t.Helper()
	h := loadHistory(t, s, id)
	if h.Status != Running || h.LastSeq() != 3 {
		t.Fatalf("%s: unexpected history %+v", id, h)
	}
	schedule, result := h.Events[1], h.Events[2]
	if max(schedule.Delay, schedule.Options.Timeout) != after ||
		result.Kind != want || result.ScheduledSeq != 2 || string(result.Payload) != "null" ||
		result.RecordedAt.Before(schedule.RecordedAt.Add(after)) {
		t.Fatalf("%s: expected %s after %v, got %+v", id, want, after, h.Events)
	}
}

func TestConcurrentDeadlineSweep(t *testing.T) {
	s := integrationStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	timer := Event{Kind: TimerStarted, Delay: time.Hour, Payload: json.RawMessage("null")}
	scheduleDeadline(t, s, "future", timer)
	fired := Event{Kind: TimerFired, ScheduledSeq: 2, Payload: json.RawMessage("null")}
	if err := s.Append(ctx, "future", 2, fired); !errors.Is(err, ErrTransition) {
		t.Fatalf("forged timer firing returned %v", err)
	}
	const delay = 5 * time.Millisecond
	timer.Delay = delay
	scheduleDeadline(t, s, "locked", timer)
	scheduleDeadline(t, s, "ready", timer)
	scheduleDeadline(t, s, "queued", Event{Kind: ActivityScheduled, Name: "post",
		Options: ActivityOptions{Timeout: delay}, Payload: json.RawMessage("42")})
	waitForDue(t, ctx, s, 3)
	if task, err := s.ClaimActivity(ctx, "worker", []string{"post"}, time.Minute); err != nil || task != nil {
		t.Fatalf("claimed expired activity before timeout was recorded: %+v, %v", task, err)
	}
	if task, err := s.ClaimDecision(ctx, "node", time.Minute); err != nil || task != nil {
		t.Fatalf("timer became a decision before firing: %+v, %v", task, err)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SELECT FROM workflow_tasks WHERE workflow_id='locked' FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	type result struct {
		n   int64
		err error
	}
	const sweepers = 4
	results := make(chan result, sweepers)
	for range sweepers {
		go func() {
			<-start
			n, err := s.FireDue(ctx)
			results <- result{n, err}
		}()
	}
	close(start)
	var total int64
	for range sweepers {
		r := <-results
		if r.err != nil {
			t.Error(r.err)
		}
		total += r.n
	}
	if total != 2 || loadHistory(t, s, "locked").Status != Sleeping {
		t.Fatalf("expected exactly two unlocked tasks to fire, fired %d", total)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if n, err := s.FireDue(ctx); err != nil || n != 1 {
		t.Fatalf("sweep after unlock: %d, %v", n, err)
	}
	if n, err := s.FireDue(ctx); err != nil || n != 0 {
		t.Fatalf("duplicate or premature wakeup: %d, %v", n, err)
	}
	checkDeadlineOutcome(t, s, "locked", TimerFired, delay)
	checkDeadlineOutcome(t, s, "ready", TimerFired, delay)
	checkDeadlineOutcome(t, s, "queued", ActivityTimedOut, delay)
	if h := loadHistory(t, s, "future"); h.Status != Sleeping || h.LastSeq() != 2 || h.Events[1].Delay != time.Hour {
		t.Fatalf("future timer changed: %+v", h)
	}
}

// Ensure the requests really reached PostgreSQL before expiry. Issuing only
// late requests would miss checks done before the lock instead of after it.
func waitForBlocked(t *testing.T, ctx context.Context, tx pgx.Tx, count int) {
	t.Helper()
	for {
		var blocked int
		var live bool
		err := tx.QueryRow(ctx, `
			SELECT count(DISTINCT pid),
			       (SELECT min(deadline) > clock_timestamp() FROM workflow_tasks)
			FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))`).Scan(&blocked, &live)
		if err != nil || !live {
			t.Fatalf("missed lock contention before expiry: %d blocked, %v", blocked, err)
		}
		if blocked == count {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestClaimBlockedAcrossDeadline(t *testing.T) {
	s := integrationStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	scheduleDeadline(t, s, "queued", Event{Kind: ActivityScheduled, Name: "post",
		Options: ActivityOptions{Timeout: time.Second}, Payload: json.RawMessage("42")})
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	// Warm the poller's prepared statement, then block the actual UPDATE.
	// SKIP LOCKED skips row locks only, not a table lock taken by DDL.
	if task, err := s.ClaimActivity(ctx, "w", []string{"other"}, time.Minute); err != nil || task != nil {
		t.Fatalf("unexpected warmup claim: %+v, %v", task, err)
	}
	if _, err := tx.Exec(ctx, "LOCK TABLE workflow_tasks IN SHARE MODE"); err != nil {
		t.Fatal(err)
	}
	var task *Task
	var claimErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		task, claimErr = s.ClaimActivity(ctx, "w", []string{"post"}, time.Minute)
	}()
	waitForBlocked(t, ctx, tx, 1)
	waitForDue(t, ctx, s, 1)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	<-done
	if claimErr != nil || task != nil {
		t.Fatalf("claim issued after expiry: %+v, %v", task, claimErr)
	}
	var untouched bool
	err = s.pool.QueryRow(ctx, "SELECT worker_id IS NULL AND attempt = 0 FROM workflow_tasks").Scan(&untouched)
	if err != nil || !untouched {
		t.Fatalf("expired poll changed ownership: %v", err)
	}
}

func TestDeadlineCheckedAfterRowLock(t *testing.T) {
	s := integrationStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const timeout = time.Second
	claim := func(id string) Lease {
		t.Helper()
		scheduleDeadline(t, s, id, Event{Kind: ActivityScheduled, Name: "post",
			Options: ActivityOptions{Timeout: timeout}, Payload: json.RawMessage("42")})
		task, err := s.ClaimActivity(ctx, "worker", []string{"post"}, time.Minute)
		if err != nil || task == nil || task.WorkflowID != id {
			t.Fatalf("claim %s: %+v, %v", id, task, err)
		}
		if err := s.Renew(ctx, task.Lease, time.Hour); err != nil {
			t.Fatal(err)
		}
		return task.Lease
	}
	outcome := Event{Kind: ActivityCompleted, ScheduledSeq: 2, Payload: json.RawMessage("42")}
	if err := s.Finish(ctx, claim("early"), outcome); err != nil {
		t.Fatal(err)
	}
	finish, renew := claim("finish"), claim("renew")
	expired := Event{Kind: ActivityTimedOut, ScheduledSeq: 2, Payload: json.RawMessage("null")}
	if err := s.Finish(ctx, finish, expired); !errors.Is(err, ErrTransition) {
		t.Fatalf("worker-reported timeout returned %v", err)
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SELECT FROM workflow_tasks WHERE deadline IS NOT NULL FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 2)
	go func() { done <- s.Finish(ctx, finish, outcome) }()
	go func() { done <- s.Renew(ctx, renew, time.Hour) }()

	waitForBlocked(t, ctx, tx, 2)
	waitForDue(t, ctx, s, 2)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := <-done; !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("request crossing deadline returned %v, want ErrLeaseLost", err)
		}
	}
	if n, err := s.FireDue(ctx); err != nil || n != 2 {
		t.Fatalf("expected two timeouts despite renewed leases: %d, %v", n, err)
	}
	checkDeadlineOutcome(t, s, "finish", ActivityTimedOut, timeout)
	checkDeadlineOutcome(t, s, "renew", ActivityTimedOut, timeout)
	if h := loadHistory(t, s, "early"); h.LastSeq() != 3 || h.Events[2].Kind != ActivityCompleted {
		t.Fatalf("timeout replaced on-time completion: %+v", h)
	}
}
