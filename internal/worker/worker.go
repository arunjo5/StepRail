// Package worker polls the coordinator and executes one leased activity at a time.
package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"time"
	"unicode/utf8"

	"execengine/internal/history"
	"execengine/internal/rpc"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Task identifies the same effect across lease reassignments and policy retries.
// ScheduledSeq is the first schedule of this call. Later schedules and lease
// attempts stay private to the protocol so the handler can reuse its key.
type Task struct {
	WorkflowID   string
	ScheduledSeq int64
	Name         string
	Input        json.RawMessage
}

// Handler must honor cancellation and return valid JSON, including null for
// no result. A returned error is a business failure visible to workflow code.
type Handler func(context.Context, Task) (json.RawMessage, error)

const (
	idleDelay  = 50 * time.Millisecond
	maxBackoff = time.Second
	rpcTimeout = 3 * time.Second
)

// Run advertises only registered handlers. On a transport failure the worker
// polls again. The coordinator alone decides when to redeliver an activity.
func Run(ctx context.Context, client rpc.EngineClient, id string, handlers map[string]Handler) error {
	if client == nil || !history.ValidName(id) || len(handlers) == 0 {
		return errors.New("worker requires a client, an ID and at least one handler")
	}
	for name, fn := range handlers {
		if !history.ValidName(name) || fn == nil {
			return errors.New("invalid activity registration")
		}
	}
	req := &rpc.PollRequest{WorkerId: id, Names: slices.Sorted(maps.Keys(handlers))}
	delay := idleDelay
	for ctx.Err() == nil {
		sent := time.Now()
		call, cancel := context.WithTimeout(ctx, rpcTimeout)
		reply, err := client.Poll(call, req)
		cancel()
		if task := reply.GetTask(); err == nil && task != nil && ctx.Err() == nil {
			err = execute(ctx, client, id, handlers[task.Name], task, sent)
			// A schedule timeout is ordinary workflow progress. Backing off
			// here can consume the next attempt's entire queue budget.
			if errors.Is(err, context.DeadlineExceeded) && task.RemainingMicros > 0 &&
				time.Since(sent).Microseconds() >= task.RemainingMicros {
				err = nil
			}
			if err == nil {
				delay = idleDelay
				continue
			}
		}
		if ctx.Err() != nil {
			break
		}
		if err == nil {
			delay = idleDelay
		} else {
			slog.Warn("worker will poll again", "worker", id, "code", status.Code(err))
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
		if err != nil {
			delay = min(2*delay, maxBackoff)
		}
	}
	return nil
}

func execute(ctx context.Context, client rpc.EngineClient, id string, fn Handler, job *rpc.Task, sent time.Time) error {
	l := job.Lease
	ttl := time.Duration(job.LeaseMillis) * time.Millisecond
	budget := time.Duration(job.RemainingMicros) * time.Microsecond
	first := job.FirstScheduledSeq
	if fn == nil || l == nil || l.WorkerId != id || !history.ValidName(l.WorkflowId) || l.Seq < 2 || l.Attempt < 1 ||
		(first != 0 && (first < 2 || first >= l.Seq)) ||
		budget < 0 || budget.Microseconds() != job.RemainingMicros ||
		ttl <= 0 || ttl.Milliseconds() != job.LeaseMillis || !utf8.Valid(job.Input) || !json.Valid(job.Input) {
		return status.Error(codes.DataLoss, "invalid activity assignment")
	}
	if first == 0 {
		first = l.Seq
	}
	// The database measured the remaining budget during Poll. Starting both
	// clocks at request send consumes transport time conservatively. Renewals
	// move only the lease deadline, never the handler's fixed deadline.
	elapsed := time.Since(sent)
	if elapsed >= ttl || (budget > 0 && elapsed >= budget) {
		return status.Error(codes.FailedPrecondition, "assignment already expired")
	}
	var work context.Context
	var cancel context.CancelFunc
	if budget > 0 {
		work, cancel = context.WithDeadline(ctx, sent.Add(budget))
	} else {
		work, cancel = context.WithCancel(ctx)
	}
	slog.Info("claimed activity", "workflow", l.WorkflowId, "seq", l.Seq, "worker", id, "attempt", l.Attempt, "name", job.Name)
	task := Task{WorkflowID: l.WorkflowId, ScheduledSeq: first, Name: job.Name, Input: bytes.Clone(job.Input)}
	done := make(chan struct{})
	var result *rpc.CompleteRequest
	go func() {
		defer close(done)
		if checkDeadline(work) == nil {
			result = invoke(work, fn, task)
		}
	}()
	defer func() {
		// A heartbeat can finish on the same tick as the schedule deadline,
		// before the context timer runs. Preserve DeadlineExceeded for the
		// handler instead of racing the timer with a manual cancellation.
		if deadline, ok := work.Deadline(); ok && !time.Now().Before(deadline) {
			<-work.Done()
		}
		cancel()
		<-done // Stop the current handler before polling for another task.
	}()

	for {
		leaseEnd := sent.Add(ttl)
		call, stop := context.WithDeadline(work, leaseEnd)
		nextBeat := sent.Add(ttl / 3)
		var beat <-chan time.Time
		// If this lease already covers the remaining work, skip a heartbeat
		// in the last polling interval. Its reply can race the database
		// timeout, and a renewal cannot buy the handler any more time.
		if d, ok := work.Deadline(); !ok || d.After(leaseEnd) || d.Sub(nextBeat) >= idleDelay {
			beat = time.After(time.Until(nextBeat))
		}
		select {
		case <-call.Done():
			stop()
			return call.Err()
		case <-done:
			defer stop()
			if err := checkDeadline(call); err != nil {
				return err
			}
			if result == nil {
				return status.Error(codes.Internal, "activity did not produce a valid result")
			}
			result.Lease = l
			_, err := client.Complete(call, result)
			return err
		case <-beat:
			if err := checkDeadline(call); err != nil {
				stop()
				return err
			}
			sent = time.Now()
			_, err := client.Heartbeat(call, l)
			if err == nil {
				err = checkDeadline(call)
			}
			stop()
			if err != nil {
				return err // Even a lost renewal response leaves ownership uncertain.
			}
		}
	}
}

// A handler can finish on the same clock tick as its timeout, before the
// context timer has signaled every child. Do not report that as a failure.
func checkDeadline(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d, ok := ctx.Deadline(); ok && !time.Now().Before(d) {
		return context.DeadlineExceeded
	}
	return nil
}

// A panic or broken return contract is not a business decision. Leave the
// lease to expire, as if this worker had crashed during the activity.
func invoke(ctx context.Context, fn Handler, task Task) (result *rpc.CompleteRequest) {
	defer func() {
		if recover() != nil {
			result = nil
		}
	}()
	payload, err := fn(ctx, task)
	if err != nil {
		payload, _ = json.Marshal(err.Error())
	}
	if !utf8.Valid(payload) || !json.Valid(payload) {
		return nil
	}
	return &rpc.CompleteRequest{Payload: payload, Failed: err != nil}
}
