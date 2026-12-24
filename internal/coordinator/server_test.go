package coordinator

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"execengine/internal/history"
	"execengine/internal/rpc"
	"execengine/internal/testdb"
	"execengine/internal/workflow"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func dialEngine(t *testing.T, s *Server) rpc.EngineClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	rpc.RegisterEngineServer(server, s)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 2)
	go func() { done <- server.Serve(lis) }()
	go func() { done <- s.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		server.Stop()
		for range 2 {
			select {
			case err := <-done:
				if err != nil && !errors.Is(err, context.Canceled) {
					t.Error(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("coordinator did not stop")
			}
		}
	})
	conn, err := grpc.NewClient("passthrough:///engine",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return rpc.NewEngineClient(conn)
}

func TestActivityFailureOverGRPC(t *testing.T) {
	store := history.New(testdb.Pool(t))
	if err := store.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	var registry workflow.Registry
	err := workflow.Register(&registry, "payment", 1, func(c *workflow.Context, cents int64) (string, error) {
		receipt, err := workflow.Activity[string](c, "post", cents)
		var failure *workflow.ActivityError
		if errors.As(err, &failure) && string(failure.Payload) == `"declined"` {
			return "", errors.New("payment rejected")
		}
		return receipt, err
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	client := dialEngine(t, New(store, &registry, 30*time.Second))
	const id, input = "payment-1", "9007199254740993"
	start := func(version int32, payload string, want codes.Code) {
		t.Helper()
		_, err := client.Start(ctx, &rpc.StartRequest{WorkflowId: id, Name: "payment", Version: version, Input: []byte(payload)})
		if status.Code(err) != want {
			t.Fatalf("Start(v%d, %s): %v, want %s", version, payload, err, want)
		}
	}
	start(2, input, codes.FailedPrecondition)
	start(1, `"wrong type"`, codes.InvalidArgument)
	start(1, "123 456", codes.InvalidArgument)
	start(1, input, codes.OK)
	start(1, "42", codes.AlreadyExists)

	waitFor := func(want history.Status) *rpc.Execution {
		t.Helper()
		for {
			e, err := client.Describe(ctx, &rpc.WorkflowID{WorkflowId: id})
			if err != nil {
				t.Fatalf("waiting for %s: %v", want, err)
			}
			if e.Status == string(want) {
				return e
			}
			select {
			case <-ctx.Done():
				t.Fatalf("waiting for %s, last execution: %v", want, e)
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	poll := func(name string) *rpc.Task {
		t.Helper()
		resp, err := client.Poll(ctx, &rpc.PollRequest{WorkerId: "worker", Names: []string{name}})
		if err != nil {
			t.Fatal(err)
		}
		return resp.Task
	}
	if e := waitFor(history.Waiting); e.Seq != 2 || e.Activity != "post" {
		t.Fatalf("unexpected waiting execution: %v", e)
	}
	if task := poll("refund"); task != nil {
		t.Fatalf("wrong queue returned %v", task)
	}
	task := poll("post")
	lease := task.GetLease()
	if lease == nil || lease.WorkflowId != id || lease.Seq != 2 || lease.WorkerId != "worker" ||
		lease.Attempt != 1 || task.Name != "post" || string(task.Input) != input {
		t.Fatalf("unexpected delivery: %v", task)
	}

	rejectLease := func(l *rpc.Lease) {
		t.Helper()
		if _, err := client.Heartbeat(ctx, l); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("heartbeat on invalid lease %v: %v", l, err)
		}
		req := &rpc.CompleteRequest{Lease: l, Payload: []byte(`"late receipt"`)}
		if _, err := client.Complete(ctx, req); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("completion on invalid lease %v: %v", l, err)
		}
	}
	rejectLease(&rpc.Lease{WorkflowId: id, Seq: lease.Seq, WorkerId: "other", Attempt: lease.Attempt})
	req := &rpc.CompleteRequest{Lease: lease, Failed: true, Payload: []byte("[")}
	if _, err := client.Complete(ctx, req); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("malformed completion: %v", err)
	}
	if _, err := client.Heartbeat(ctx, lease); err != nil {
		t.Fatal(err)
	}
	req.Payload = []byte(`"declined"`)
	if _, err := client.Complete(ctx, req); err != nil {
		t.Fatal(err)
	}
	rejectLease(lease)
	const result = `"payment rejected"`
	if e := waitFor(history.Failed); e.Seq != 4 || string(e.Result) != result {
		t.Fatalf("unexpected workflow failure: %v", e)
	}
	start(1, input, codes.OK) // A lost start ack cannot reopen a failed payment.
	if task := poll("post"); task != nil {
		t.Fatalf("completed activity redelivered: %v", task)
	}
	h, err := store.Load(ctx, id)
	if err != nil || h.Status != history.Failed || h.LastSeq() != 4 ||
		h.Events[2].Kind != history.ActivityFailed || h.Events[2].ScheduledSeq != lease.Seq ||
		string(h.Events[2].Payload) != string(req.Payload) || string(h.Events[3].Payload) != result {
		t.Fatalf("unexpected durable history: %+v, %v", h, err)
	}
}

// A coordinator can die after claiming a decision but before scheduling work.
// The replacement has no in-memory notification. It must scan for the expired
// claim, then hold the new lease through a replay longer than the initial TTL.
func TestRecoverAndRenewDecision(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool := testdb.Pool(t)
	store := history.New(pool)
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := store.Start(ctx, "lost", "echo", 1, []byte("25")); err != nil {
		t.Fatal(err)
	}
	old, err := store.ClaimDecision(ctx, "crashed", 100*time.Millisecond)
	if err != nil || old == nil {
		t.Fatalf("missing initial claim: %v", err)
	}

	var registry workflow.Registry
	entered, release := make(chan struct{}, 1), make(chan struct{})
	err = workflow.Register(&registry, "echo", 1, func(_ *workflow.Context, n int) (int, error) {
		// A test-only barrier lets us inspect the lease during replay.
		entered <- struct{}{}
		select {
		case <-release:
			return n, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	s := New(store, &registry, time.Second)
	client := dialEngine(t, s)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("replacement missed the pending decision")
	}
	var deadline time.Time
	err = pool.QueryRow(ctx, `SELECT available_at FROM workflow_tasks
		WHERE workflow_id='lost' AND worker_id=$1 AND attempt=2`, s.id).Scan(&deadline)
	if err != nil {
		t.Fatal(err)
	}
	// Wait on the database clock so host and database time need not agree.
	for {
		var elapsed bool
		err = pool.QueryRow(ctx, "SELECT clock_timestamp() > $1::timestamptz", deadline).Scan(&elapsed)
		if err != nil {
			t.Fatal(err)
		}
		if elapsed {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if task, err := store.ClaimDecision(ctx, "third", time.Minute); task != nil || err != nil {
		t.Fatalf("live decision was not renewed: %+v, %v", task, err)
	}
	late := history.Event{Kind: history.WorkflowCompleted, Payload: []byte("99")}
	if err := store.Finish(ctx, old.Lease, late); !errors.Is(err, history.ErrLeaseLost) {
		t.Fatalf("late decision returned %v", err)
	}
	close(release)
	for {
		e, err := client.Describe(ctx, &rpc.WorkflowID{WorkflowId: "lost"})
		if err != nil {
			t.Fatal(err)
		}
		if e.Status == "completed" {
			if e.Seq != 2 || string(e.Result) != "25" {
				t.Fatalf("wrong outcome: %v", e)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}
