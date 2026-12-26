// Package coordinator owns the database connection and the workflow code.
// Workers exchange only leased activity inputs and outcomes over gRPC.
package coordinator

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"time"

	"execengine/internal/history"
	"execengine/internal/rpc"
	"execengine/internal/workflow"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	rpc.UnimplementedEngineServer
	store    *history.Store
	registry *workflow.Registry
	ttl      time.Duration
	id       string
	wake     chan struct{}
}

func New(store *history.Store, registry *workflow.Registry, ttl time.Duration) *Server {
	return &Server{
		store: store, registry: registry, ttl: ttl,
		id: "coordinator-" + rand.Text(), wake: make(chan struct{}, 1),
	}
}

// notify is only a latency optimization. Run also scans at startup and after
// idle periods, including when the process died between commit and notification.
func (s *Server) notify() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Server) Start(ctx context.Context, req *rpc.StartRequest) (*rpc.Ack, error) {
	if !history.ValidName(req.GetWorkflowId()) || !history.ValidName(req.Name) || req.Version < 1 {
		return nil, status.Error(codes.InvalidArgument, "workflow ID, name and positive version required")
	}
	if err := s.registry.ValidateInput(req.Name, int(req.Version), req.Input); err != nil {
		return nil, rpcError(err)
	}
	if err := s.store.Start(ctx, req.WorkflowId, req.Name, int(req.Version), req.Input); err != nil {
		return nil, rpcError(err)
	}
	s.notify()
	return &rpc.Ack{}, nil
}

func (s *Server) Describe(ctx context.Context, req *rpc.WorkflowID) (*rpc.Execution, error) {
	if !history.ValidName(req.GetWorkflowId()) {
		return nil, status.Error(codes.InvalidArgument, "workflow ID required")
	}
	h, err := s.store.Load(ctx, req.WorkflowId)
	if err != nil {
		return nil, rpcError(err)
	}
	out := &rpc.Execution{Status: string(h.Status), Seq: h.LastSeq()}
	last := h.Events[len(h.Events)-1]
	if d := max(last.Delay, last.Options.Timeout); d > 0 {
		out.DeadlineUnixMicros = last.RecordedAt.Add(d).UnixMicro()
	}
	switch h.Status {
	case history.Waiting:
		out.Activity = last.Name
	case history.Completed, history.Failed:
		out.Result = last.Payload
	}
	return out, nil
}

func (s *Server) Poll(ctx context.Context, req *rpc.PollRequest) (*rpc.PollResponse, error) {
	if len(req.GetNames()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "activity names required")
	}
	task, err := s.store.ClaimActivity(ctx, req.WorkerId, req.Names, s.ttl)
	if err != nil {
		return nil, rpcError(err)
	}
	if task == nil {
		return &rpc.PollResponse{}, nil
	}
	return &rpc.PollResponse{Task: &rpc.Task{
		Lease: &rpc.Lease{
			WorkflowId: task.WorkflowID, Seq: task.Seq,
			WorkerId: task.WorkerID, Attempt: task.Attempt,
		},
		Name: task.Name, Input: task.Input, LeaseMillis: s.ttl.Milliseconds(),
		FirstScheduledSeq: task.FirstScheduledSeq, RemainingMicros: task.RemainingMicros,
	}}, nil
}

func parseLease(l *rpc.Lease) (history.Lease, error) {
	if !history.ValidName(l.GetWorkflowId()) || !history.ValidName(l.WorkerId) || l.Seq < 2 || l.Attempt < 1 {
		return history.Lease{}, status.Error(codes.InvalidArgument, "incomplete activity lease")
	}
	return history.Lease{WorkflowID: l.WorkflowId, Seq: l.Seq, WorkerID: l.WorkerId, Attempt: l.Attempt}, nil
}

func (s *Server) Heartbeat(ctx context.Context, req *rpc.Lease) (*rpc.Ack, error) {
	lease, err := parseLease(req)
	if err != nil {
		return nil, err
	}
	if err := s.store.Renew(ctx, lease, s.ttl); err != nil {
		return nil, rpcError(err)
	}
	return &rpc.Ack{}, nil
}

func (s *Server) Complete(ctx context.Context, req *rpc.CompleteRequest) (*rpc.Ack, error) {
	lease, err := parseLease(req.GetLease())
	if err != nil {
		return nil, err
	}
	event := history.Event{Kind: history.ActivityCompleted, ScheduledSeq: lease.Seq, Payload: req.Payload}
	if req.Failed {
		event.Kind = history.ActivityFailed
	}
	if err := s.store.Finish(ctx, lease, event); err != nil {
		return nil, rpcError(err)
	}
	s.notify()
	return &rpc.Ack{}, nil
}

func rpcError(err error) error {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	case errors.Is(err, history.ErrNotFound):
		return status.Error(codes.NotFound, history.ErrNotFound.Error())
	case errors.Is(err, history.ErrIDInUse):
		return status.Error(codes.AlreadyExists, history.ErrIDInUse.Error())
	case errors.Is(err, history.ErrInvalid), errors.Is(err, workflow.ErrCodec):
		return status.Error(codes.InvalidArgument, "invalid name, version or JSON payload")
	case errors.Is(err, workflow.ErrNotRegistered):
		return status.Error(codes.FailedPrecondition, workflow.ErrNotRegistered.Error())
	case errors.Is(err, history.ErrLeaseLost), errors.Is(err, history.ErrTransition), errors.Is(err, history.ErrConflict):
		return status.Error(codes.FailedPrecondition, history.ErrLeaseLost.Error())
	default:
		slog.Error("store operation failed", "error", err)
		return status.Error(codes.Unavailable, "store operation failed")
	}
}
