package coordinator

import (
	"context"
	"errors"
	"testing"
	"time"

	"execengine/internal/history"
	"execengine/internal/rpc"
	"execengine/internal/testdb"
	"execengine/internal/workflow"
)

func TestDecisionConcurrencyBounds(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var s Server
	for _, n := range []int{-1, 0, 1, 64, 65} {
		err := s.RunWithConcurrency(ctx, n)
		if (err == nil) != (n >= 1 && n <= 64) {
			t.Errorf("RunWithConcurrency(%d) returned %v", n, err)
		}
	}
}

// Hold a decision inside workflow code, before it can append anything.
// Another decision loop must finish a different workflow without a worker.
func TestConcurrentDecisions(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	store := history.New(testdb.Pool(t))
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var registry workflow.Registry
	err := workflow.Register(&registry, "echo", 1, func(_ *workflow.Context, value int) (int, error) {
		if value == 1 {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		return value, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	s := New(store, &registry, 30*time.Second)
	done := make(chan error, 1)
	go func() { done <- s.RunWithConcurrency(ctx, 2) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(3 * time.Second):
			t.Error("decision loops did not stop")
		}
	})
	start := func(id, value string) {
		t.Helper()
		_, err := s.Start(ctx, &rpc.StartRequest{WorkflowId: id, Name: "echo", Version: 1, Input: []byte(value)})
		if err != nil {
			t.Fatal(err)
		}
	}
	check := func(id, want string) {
		t.Helper()
		for {
			h, err := store.Load(ctx, id)
			if err != nil {
				t.Fatalf("%s: %v", id, err)
			}
			if h.Status == history.Running {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			if h.Status != history.Completed || h.LastSeq() != 2 || string(h.Events[1].Payload) != want {
				t.Fatalf("unexpected history for %s: %+v", id, h)
			}
			return
		}
	}
	start("slow", "1")
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	start("fast", "2")
	check("fast", "2")
	close(release)
	check("slow", "1")
}

// Two loops on one coordinator share their owner ID. Hold history at the
// same sequence while the second loop reclaims work from the first.
// Only the attempt number can fence the stale replay in this window.
func TestSameCoordinatorReclaim(t *testing.T) {
	ctx := t.Context()
	db := testdb.Pool(t)
	store := history.New(db)
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var registry workflow.Registry
	if err := workflow.Register(&registry, "echo", 1, func(_ *workflow.Context, n int) (int, error) { return n, nil }); err != nil {
		t.Fatal(err)
	}
	s := New(store, &registry, time.Minute)
	if err := store.Start(ctx, "order", "echo", 1, []byte("42")); err != nil {
		t.Fatal(err)
	}
	claim := func(attempt int64) *history.Task {
		t.Helper()
		task, err := store.ClaimDecision(ctx, s.id, s.ttl)
		if err != nil || task == nil || task.Attempt != attempt || task.Seq != 1 || task.WorkerID != s.id {
			t.Fatalf("claim %d: %+v, %v", attempt, task, err)
		}
		return task
	}
	first := claim(1)
	if _, err := db.Exec(ctx, "UPDATE workflow_tasks SET available_at=clock_timestamp() - interval '1 second' WHERE workflow_id='order'"); err != nil {
		t.Fatal(err)
	}
	second := claim(2)
	if err := s.decide(ctx, first); !errors.Is(err, history.ErrLeaseLost) {
		t.Fatalf("stale decision: %v", err)
	}
	if err := s.decide(ctx, second); err != nil {
		t.Fatal(err)
	}
	h, err := store.Load(ctx, "order")
	if err != nil || h.Status != history.Completed || h.LastSeq() != 2 || string(h.Events[1].Payload) != "42" {
		t.Fatalf("unexpected history: %+v, %v", h, err)
	}
}
