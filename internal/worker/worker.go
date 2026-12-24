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

// Task identifies the same effect across reassignments. Lease attempts belong
// to the worker protocol and must never be part of an external idempotency key.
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
	if fn == nil || l == nil || l.WorkerId != id || !history.ValidName(l.WorkflowId) || l.Seq < 2 || l.Attempt < 1 ||
		ttl <= 0 || ttl.Milliseconds() != job.LeaseMillis || !utf8.Valid(job.Input) || !json.Valid(job.Input) {
		return status.Error(codes.DataLoss, "invalid activity assignment")
	}
	// Count from request send time, so transport delays consume the lease
	// budget instead of extending it. The coordinator fences every write.
	if time.Since(sent) >= ttl {
		return status.Error(codes.FailedPrecondition, "lease already expired")
	}
	slog.Info("claimed activity", "workflow", l.WorkflowId, "seq", l.Seq, "worker", id, "attempt", l.Attempt, "name", job.Name)
	task := Task{WorkflowID: l.WorkflowId, ScheduledSeq: l.Seq, Name: job.Name, Input: bytes.Clone(job.Input)}
	work, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	var result *rpc.CompleteRequest
	go func() {
		defer close(done)
		result = invoke(work, fn, task)
	}()
	defer func() {
		cancel()
		<-done // Stop the current handler before polling for another task.
	}()

	for {
		call, stop := context.WithDeadline(ctx, sent.Add(ttl))
		select {
		case <-call.Done():
			stop()
			return call.Err()
		case <-done:
			defer stop()
			if result == nil {
				return status.Error(codes.Internal, "activity did not produce a valid result")
			}
			if err := call.Err(); err != nil {
				return err
			}
			result.Lease = l
			_, err := client.Complete(call, result)
			return err
		case <-time.After(time.Until(sent.Add(ttl / 3))):
			sent = time.Now()
			_, err := client.Heartbeat(call, l)
			if err == nil {
				err = call.Err()
			}
			stop()
			if err != nil {
				return err // Even a lost renewal response leaves ownership uncertain.
			}
		}
	}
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
