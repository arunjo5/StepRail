package worker

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"execengine/internal/rpc"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type fakeClient struct {
	rpc.EngineClient
	poll      func(*rpc.PollRequest) (*rpc.Task, error)
	heartbeat func(context.Context, *rpc.Lease) error
	complete  func(*rpc.CompleteRequest) error
}

func (f fakeClient) Poll(_ context.Context, r *rpc.PollRequest, _ ...grpc.CallOption) (*rpc.PollResponse, error) {
	task, err := f.poll(r)
	return &rpc.PollResponse{Task: task}, err
}

func (f fakeClient) Heartbeat(ctx context.Context, l *rpc.Lease, _ ...grpc.CallOption) (*rpc.Ack, error) {
	return &rpc.Ack{}, f.heartbeat(ctx, l)
}

func (f fakeClient) Complete(_ context.Context, r *rpc.CompleteRequest, _ ...grpc.CallOption) (*rpc.Ack, error) {
	return &rpc.Ack{}, f.complete(r)
}

func assignment(attempt int64) *rpc.Task {
	return &rpc.Task{
		Lease: &rpc.Lease{WorkflowId: "payment", Seq: 4, WorkerId: "w", Attempt: attempt},
		Name:  "post", Input: []byte("2500"), LeaseMillis: 300,
	}
}

// The virtual clock covers a network outage and several lease periods without
// relying on real scheduling delays or weakening the worker's deadlines.
func TestPollRenewAndRedeliver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		unavailable := status.Error(codes.Unavailable, "connection lost")
		var polls []time.Time
		var beats, reports int
		client := fakeClient{
			poll: func(req *rpc.PollRequest) (*rpc.Task, error) {
				if req.WorkerId != "w" || !slices.Equal(req.Names, []string{"post", "refund"}) {
					t.Fatalf("wrong registration: %v", req)
				}
				polls = append(polls, time.Now())
				switch n := len(polls); {
				case n <= 7:
					return nil, unavailable
				case n == 8:
					return nil, nil
				case n <= 10:
					beats = 0
					return assignment(int64(n - 8)), nil
				default:
					t.Fatal("unexpected poll")
					return nil, nil
				}
			},
			heartbeat: func(_ context.Context, lease *rpc.Lease) error {
				if !proto.Equal(lease, assignment(int64(reports+1)).Lease) {
					t.Fatal("renewed a different lease")
				}
				beats++
				return nil
			},
			complete: func(req *rpc.CompleteRequest) error {
				if !proto.Equal(req.Lease, assignment(int64(reports+1)).Lease) || req.Failed || string(req.Payload) != `"receipt"` || beats < 3 {
					t.Fatalf("unexpected completion: %v after %d heartbeats", req, beats)
				}
				reports++
				if reports == 1 {
					return unavailable // The result may have committed. Poll for a fresh claim.
				}
				cancel()
				return nil
			},
		}
		fn := func(ctx context.Context, task Task) (json.RawMessage, error) {
			if task.WorkflowID != "payment" || task.ScheduledSeq != 4 || task.Name != "post" || string(task.Input) != "2500" {
				t.Errorf("wrong activity identity or input: %+v", task)
			}
			time.Sleep(350 * time.Millisecond)
			return json.RawMessage(`"receipt"`), ctx.Err()
		}
		if err := Run(ctx, client, "w", map[string]Handler{"refund": fn, "post": fn}); err != nil || reports != 2 {
			t.Fatalf("run returned %v after %d reports", err, reports)
		}
		delay := idleDelay
		for i := 1; i <= 7; i++ {
			if got := polls[i].Sub(polls[i-1]); got != delay {
				t.Fatalf("poll %d delayed by %v, want %v", i, got, delay)
			}
			delay = min(2*delay, maxBackoff)
		}
	})
}

func TestLostLeaseDiscardsResult(t *testing.T) {
	for _, reason := range []string{"stale", "unreachable", "timeout", "shutdown"} {
		t.Run(reason, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				exited := make(chan struct{})
				polls := 0
				client := fakeClient{
					poll: func(*rpc.PollRequest) (*rpc.Task, error) {
						polls++
						if polls == 1 {
							return assignment(1), nil
						}
						select {
						case <-exited:
						default:
							t.Error("polled before the handler exited")
						}
						cancel()
						return nil, nil
					},
					heartbeat: func(call context.Context, _ *rpc.Lease) error {
						switch reason {
						case "stale":
							return status.Error(codes.FailedPrecondition, "expired")
						case "unreachable":
							return status.Error(codes.Unavailable, "offline")
						case "shutdown":
							cancel()
						}
						<-call.Done()
						return call.Err()
					},
					complete: func(*rpc.CompleteRequest) error {
						t.Error("submitted a stale result")
						return nil
					},
				}
				fn := func(ctx context.Context, _ Task) (json.RawMessage, error) {
					<-ctx.Done()
					close(exited)
					return json.RawMessage("123"), nil
				}
				if err := Run(ctx, client, "w", map[string]Handler{"post": fn}); err != nil || ctx.Err() != context.Canceled {
					t.Fatalf("worker failed to recover: %v, %v", err, ctx.Err())
				}
				select {
				case <-exited:
				default:
					t.Error("handler still running after shutdown")
				}
			})
		})
	}
}

func TestOnlyBusinessErrorsBecomeFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		var polls, calls, reports int
		client := fakeClient{
			poll: func(*rpc.PollRequest) (*rpc.Task, error) {
				polls++
				task := assignment(int64(polls))
				switch polls {
				case 1:
					task.Name = "unknown"
				case 2:
					time.Sleep(350 * time.Millisecond) // Already expired upon delivery.
				}
				return task, nil
			},
			complete: func(req *rpc.CompleteRequest) error {
				reports++
				if !req.Failed || string(req.Payload) != `"declined"` || req.Lease.Attempt != 5 {
					t.Errorf("unexpected recorded outcome: %v", req)
				}
				cancel()
				return nil
			},
		}
		fn := func(context.Context, Task) (json.RawMessage, error) {
			calls++
			switch calls {
			case 1:
				panic("broken handler")
			case 2:
				return json.RawMessage("invalid"), nil
			default:
				return nil, errors.New("declined")
			}
		}
		if err := Run(ctx, client, "w", map[string]Handler{"post": fn}); err != nil || reports != 1 || calls != 3 {
			t.Fatalf("run returned %v after %d handler calls and %d reports", err, calls, reports)
		}
	})
}
