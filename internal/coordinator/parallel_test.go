package coordinator

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"execengine/internal/history"
	"execengine/internal/rpc"
	"execengine/internal/testdb"
	"execengine/internal/worker"
	"execengine/internal/workflow"
)

// Stop one handler inside its activity. A second worker should finish a
// different execution before the first can return, without stealing its task.
func TestIndependentWorkflows(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	store := history.New(testdb.Pool(t))
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var registry workflow.Registry
	if err := workflow.Register(&registry, "echo", 1, func(c *workflow.Context, n int) (int, error) {
		return workflow.Activity[int](c, "echo", n)
	}); err != nil {
		t.Fatal(err)
	}
	client := dialEngine(t, New(store, &registry, time.Second))
	started := make(chan string, 3)
	release := make(chan struct{})
	done := make(chan error, 2)
	for _, id := range []string{"a", "b"} {
		go func() {
			handler := func(ctx context.Context, task worker.Task) (json.RawMessage, error) {
				select {
				case started <- id + "/" + task.WorkflowID:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				if task.WorkflowID == "slow" {
					select {
					case <-release:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				return task.Input, nil
			}
			done <- worker.Run(ctx, client, id, map[string]worker.Handler{"echo": handler})
		}()
	}
	t.Cleanup(func() {
		cancel()
		for range 2 {
			select {
			case err := <-done:
				if err != nil {
					t.Error(err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("worker did not exit")
			}
		}
	})
	start := func(id, input string) string {
		t.Helper()
		if _, err := client.Start(ctx, &rpc.StartRequest{WorkflowId: id, Name: "echo", Version: 1, Input: []byte(input)}); err != nil {
			t.Fatal(err)
		}
		select {
		case claim := <-started:
			return claim
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return ""
		}
	}
	check := func(id, result string) {
		t.Helper()
		for {
			state, err := client.Describe(ctx, &rpc.WorkflowID{WorkflowId: id})
			if err != nil {
				t.Fatal(err)
			}
			if state.Status == "completed" {
				if state.Seq != 4 || string(state.Result) != result {
					t.Fatalf("%s ended with %+v", id, state)
				}
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	slow := start("slow", "41")
	fast := start("fast", "73")
	if !(slow == "a/slow" && fast == "b/fast" || slow == "b/slow" && fast == "a/fast") {
		t.Fatalf("expected distinct concurrent workers, got %s and %s", slow, fast)
	}
	check("fast", "73")
	close(release)
	check("slow", "41")
}
