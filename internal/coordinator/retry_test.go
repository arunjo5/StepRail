package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"execengine/internal/history"
	"execengine/internal/rpc"
	"execengine/internal/testdb"
	"execengine/internal/worker"
	"execengine/internal/workflow"
)

// Exercise the real heartbeat loop and both retry paths through gRPC. The
// first handler outlives a lease, the next fails and the third succeeds.
func TestTimeoutFailureAndRetryOverGRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	store := history.New(testdb.Pool(t))
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	opts := workflow.ActivityOptions{
		Timeout: 750 * time.Millisecond, MaxAttempts: 3,
		InitialBackoff: 80 * time.Millisecond, MaxBackoff: 160 * time.Millisecond,
	}
	var registry workflow.Registry
	err := workflow.Register(&registry, "charge", 1, func(c *workflow.Context, cents int64) (string, error) {
		return workflow.ActivityWithOptions[string](c, "post", cents, opts)
	})
	if err != nil {
		t.Fatal(err)
	}
	client := dialEngine(t, New(store, &registry, 300*time.Millisecond))
	const id = "order-985"
	started := make(chan struct{})
	var calls []worker.Task
	handle := func(work context.Context, task worker.Task) (json.RawMessage, error) {
		calls = append(calls, task)
		if _, ok := work.Deadline(); !ok {
			t.Error("worker did not receive the schedule deadline")
		}
		switch len(calls) {
		case 1:
			close(started)
			<-work.Done()
			if !errors.Is(work.Err(), context.DeadlineExceeded) {
				deadline, _ := work.Deadline()
				t.Errorf("handler exited with %v, remaining budget %s", work.Err(), time.Until(deadline))
			}
			return json.RawMessage(`"late receipt"`), nil
		case 2:
			return nil, errors.New("busy")
		default:
			return json.RawMessage(`"receipt"`), nil
		}
	}
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx, client, "worker", map[string]worker.Handler{"post": handle}) }()
	_, err = client.Start(ctx, &rpc.StartRequest{WorkflowId: id, Name: "charge", Version: 1, Input: []byte("2500")})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	state, err := client.Describe(ctx, &rpc.WorkflowID{WorkflowId: id})
	if err != nil || state.Status != "waiting" || state.Activity != "post" {
		t.Fatalf("expected running activity, got %v, %v", state, err)
	}
	var h history.History
	for {
		h, err = store.Load(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if h.Status == history.Completed || h.Status == history.Failed {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if len(calls) != 3 {
		t.Fatalf("handler ran %d times, want 3", len(calls))
	}
	for _, call := range calls {
		if call.WorkflowID != id || call.ScheduledSeq != 2 || string(call.Input) != "2500" {
			t.Fatalf("changed effect identity or input: %+v", call)
		}
	}
	want := []history.Kind{
		history.WorkflowStarted, history.ActivityScheduled, history.ActivityTimedOut,
		history.TimerStarted, history.TimerFired, history.ActivityScheduled, history.ActivityFailed,
		history.TimerStarted, history.TimerFired, history.ActivityScheduled, history.ActivityCompleted, history.WorkflowCompleted,
	}
	var kinds []history.Kind
	for _, e := range h.Events {
		kinds = append(kinds, e.Kind)
	}
	if !reflect.DeepEqual(kinds, want) {
		t.Fatalf("got %v, want %v", kinds, want)
	}
	if h.Events[1].RecordedAt.Add(opts.Timeout).UnixMicro() != state.DeadlineUnixMicros ||
		h.Events[3].Delay != opts.InitialBackoff || h.Events[7].Delay != opts.MaxBackoff ||
		string(h.Events[6].Payload) != `"busy"` || string(h.Events[11].Payload) != `"receipt"` {
		t.Fatalf("incorrect deadline, backoff or outcome: %+v", h.Events)
	}
	if next, err := registry.Replay(h); next != nil || err != nil {
		t.Fatalf("replaying the terminal stream returned %+v, %v", next, err)
	}
}
