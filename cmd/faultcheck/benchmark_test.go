package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"execengine/internal/rpc"

	"google.golang.org/grpc"
)

func TestRoundRatesAndNearestRank(t *testing.T) {
	got := rates([]time.Duration{5 * time.Second, time.Second, 2 * time.Second, 4 * time.Second, 500 * time.Millisecond}, 100)
	if !slices.Equal(got, []float64{20, 25, 50, 100, 200}) || percentile(got, 50) != 50 {
		t.Fatalf("unexpected rates %v", got)
	}
	values := make([]time.Duration, 300)
	for i := range values {
		values[i] = time.Duration(i+1) * time.Millisecond
	}
	for p, want := range map[int]int{50: 150, 95: 285, 99: 297, 100: 300} {
		if got := percentile(values, p); got != time.Duration(want)*time.Millisecond {
			t.Fatalf("p%d = %s, want %d ms", p, got, want)
		}
	}
	if percentile(values[:2], 95) != 2*time.Millisecond {
		t.Fatal("fractional rank should round up")
	}
}

func TestBoundedRunsEachSampleOnce(t *testing.T) {
	var seen [307]atomic.Int32
	var active [12]atomic.Bool
	err := bounded(t.Context(), len(seen), len(active), func(_ context.Context, slot, i int) error {
		if active[slot].Swap(true) {
			return fmt.Errorf("concurrent use of lane %d", slot)
		}
		defer active[slot].Store(false)
		seen[i].Add(1)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := range seen {
		if n := seen[i].Load(); n != 1 {
			t.Fatalf("sample %d ran %d times", i, n)
		}
	}
}

type loadClient struct {
	rpc.EngineClient
	describe func(context.Context, string) (*rpc.Execution, error)
}

func (c loadClient) Start(context.Context, *rpc.StartRequest, ...grpc.CallOption) (*rpc.Ack, error) {
	return &rpc.Ack{}, nil
}

func (c loadClient) Describe(ctx context.Context, req *rpc.WorkflowID, _ ...grpc.CallOption) (*rpc.Execution, error) {
	return c.describe(ctx, req.WorkflowId)
}

func TestThroughputIncludesLastReceipt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		orders := make([]purchase, 2*clients+1)
		for i := range orders {
			orders[i].request = &rpc.StartRequest{WorkflowId: fmt.Sprint(i)}
		}
		last := orders[len(orders)-1].request.WorkflowId
		polls := 0
		client := loadClient{describe: func(_ context.Context, id string) (*rpc.Execution, error) {
			if id == last {
				polls++
				if polls == 1 {
					return &rpc.Execution{Status: "waiting", Seq: 4}, nil
				}
				time.Sleep(time.Second)
			}
			return &rpc.Execution{Status: "completed", Seq: 6, Result: []byte(id)}, nil
		}}
		elapsed, err := execute(t.Context(), client, orders)
		if err != nil || elapsed != time.Second+describeInterval {
			t.Fatalf("elapsed=%s err=%v", elapsed, err)
		}
		for _, p := range orders {
			if string(p.receipt) != p.request.WorkflowId {
				t.Fatalf("missing or misattributed receipt for %s", p.request.WorkflowId)
			}
		}
	})
}

func TestThroughputRejectsIncompleteBatches(t *testing.T) {
	for _, bad := range []*rpc.Execution{
		{Status: "failed", Seq: 6}, {Status: "completed", Seq: 4}, nil,
	} {
		synctest.Test(t, func(t *testing.T) {
			client := loadClient{describe: func(ctx context.Context, id string) (*rpc.Execution, error) {
				if id == "ok" {
					return &rpc.Execution{Status: "completed", Seq: 6}, nil
				}
				if bad == nil {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return bad, nil
			}}
			orders := []purchase{{request: &rpc.StartRequest{WorkflowId: "ok"}}, {request: &rpc.StartRequest{WorkflowId: "bad"}}}
			_, err := execute(t.Context(), client, orders)
			if err == nil || bad == nil && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("response=%v err=%v", bad, err)
			}
		})
	}
}
