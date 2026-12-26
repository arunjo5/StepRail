package worker

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"execengine/internal/rpc"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestRenewalCannotExtendActivityTimeout(t *testing.T) {
	for _, phase := range []string{"handler", "heartbeat"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				sent := time.Now()
				job := assignment(1) // 300ms lease
				job.RemainingMicros = 355123
				deadline := sent.Add(355123 * time.Microsecond)
				time.Sleep(27 * time.Millisecond) // Transit time of the Poll response.
				var beats int
				client := fakeClient{
					heartbeat: func(call context.Context, _ *rpc.Lease) error {
						beats++
						if beats == 3 {
							if d, ok := call.Deadline(); !ok || !d.Equal(deadline) {
								t.Fatalf("heartbeat deadline = %v, want %v", d, deadline)
							}
							if phase == "heartbeat" {
								<-call.Done()
								return call.Err()
							}
						}
						return nil
					},
					complete: func(*rpc.CompleteRequest) error {
						t.Fatal("reported timeout as an activity result")
						return nil
					},
				}
				handler := func(work context.Context, _ Task) (json.RawMessage, error) {
					if d, ok := work.Deadline(); !ok || !d.Equal(deadline) {
						t.Errorf("handler deadline = %v, want %v", d, deadline)
					}
					<-work.Done()
					if !errors.Is(work.Err(), context.DeadlineExceeded) {
						t.Errorf("handler canceled with %v", work.Err())
					}
					return nil, work.Err()
				}
				err := execute(ctx, client, "w", handler, job, sent)
				if !errors.Is(err, context.DeadlineExceeded) || beats != 3 || !time.Now().Equal(deadline) {
					t.Fatalf("worker stopped at %v after %d renewals with %v", time.Now(), beats, err)
				}
			})
		})
	}
}

type completionProbe struct {
	rpc.EngineClient
	deadline time.Time
	request  *rpc.CompleteRequest
}

func (p *completionProbe) Complete(ctx context.Context, req *rpc.CompleteRequest, _ ...grpc.CallOption) (*rpc.Ack, error) {
	p.deadline, _ = ctx.Deadline()
	p.request = req
	return &rpc.Ack{}, nil
}

func TestRetryPreservesEffectIdentityAndUsesCurrentLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		original := assignment(1)
		retry := assignment(1)
		retry.Lease.Seq, retry.FirstScheduledSeq = 8, 4
		redelivery := assignment(2)
		redelivery.Lease.Seq, redelivery.FirstScheduledSeq = 8, 4
		for _, job := range []*rpc.Task{original, retry, redelivery} {
			job.RemainingMicros = 90000
			handler := func(_ context.Context, task Task) (json.RawMessage, error) {
				if task.WorkflowID != "payment" || task.ScheduledSeq != 4 || string(task.Input) != "2500" {
					t.Errorf("effect identity or input changed: %+v", task)
				}
				return json.RawMessage(`"receipt"`), nil
			}
			probe := &completionProbe{}
			sent := time.Now()
			if err := execute(t.Context(), probe, "w", handler, job, sent); err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(probe.request.GetLease(), job.Lease) || !probe.deadline.Equal(sent.Add(90*time.Millisecond)) {
				t.Fatalf("wrong completion lease or deadline: %v, %v", probe.request, probe.deadline)
			}
		}
	})
}

func TestRejectExpiredOrMalformedBudgetAndIdentity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sent := time.Now()
		time.Sleep(20 * time.Millisecond)
		for _, test := range []struct {
			first, micros int64
			want          codes.Code
		}{
			{0, 20000, codes.FailedPrecondition}, // Expired in transit.
			{0, -1, codes.DataLoss},
			{0, math.MaxInt64, codes.DataLoss},
			{1, 0, codes.DataLoss}, // WorkflowStarted cannot identify an activity.
			{4, 0, codes.DataLoss}, // The first schedule must precede a retry.
			{5, 0, codes.DataLoss},
		} {
			job := assignment(1)
			job.FirstScheduledSeq, job.RemainingMicros = test.first, test.micros
			fn := func(context.Context, Task) (json.RawMessage, error) {
				t.Error("invoked an invalid assignment")
				return nil, nil
			}
			err := execute(t.Context(), fakeClient{}, "w", fn, job, sent)
			if status.Code(err) != test.want {
				t.Errorf("first=%d, remaining=%d: got %v, want %v", test.first, test.micros, err, test.want)
			}
		}
	})
}

func TestActivityTimeoutDoesNotTriggerTransportBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		polls := 0
		client := fakeClient{
			poll: func(*rpc.PollRequest) (*rpc.Task, error) {
				polls++
				if polls == 2 {
					cancel()
					return nil, nil
				}
				task := assignment(1)
				task.RemainingMicros = 20000
				return task, nil
			},
		}
		fn := func(ctx context.Context, _ Task) (json.RawMessage, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		err := Run(ctx, client, "w", map[string]Handler{"post": fn})
		if err != nil || polls != 2 || time.Since(start) != 20*time.Millisecond {
			t.Fatalf("worker returned %v after %d polls in %v", err, polls, time.Since(start))
		}
	})
}

func TestHeartbeatAtExpiryCannotMaskTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := assignment(1) // A heartbeat would arrive one microsecond before expiry.
		job.RemainingMicros = 100001
		client := fakeClient{
			heartbeat: func(context.Context, *rpc.Lease) error {
				t.Fatal("renewed a lease in the final poll interval despite already covering the timeout")
				return status.Error(codes.FailedPrecondition, "already timed out")
			},
		}
		handler := func(ctx context.Context, _ Task) (json.RawMessage, error) {
			<-ctx.Done()
			if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
				t.Errorf("handler exited with %v", ctx.Err())
			}
			return nil, ctx.Err()
		}
		if err := execute(t.Context(), client, "w", handler, job, time.Now()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("worker returned %v", err)
		}
	})
}
