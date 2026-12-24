package coordinator

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"execengine/internal/history"
)

// Run drains durable workflow decisions. Activity execution never occupies
// this loop. A failed replay keeps its lease until expiry so one broken
// workflow cannot immediately monopolize the next claim.
func (s *Server) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		task, err := s.store.ClaimDecision(ctx, s.id, s.ttl)
		if err == nil && task != nil {
			if err := s.decide(ctx, task); err != nil && ctx.Err() == nil && !errors.Is(err, history.ErrLeaseLost) {
				slog.Error("workflow decision failed", "workflow", task.WorkflowID, "seq", task.Seq, "error", err)
			}
			continue
		}
		if err != nil && ctx.Err() == nil {
			slog.Error("decision poll failed", "error", err)
		}
		select {
		case <-ctx.Done():
		case <-s.wake:
		case <-time.After(100 * time.Millisecond):
		}
	}
	return nil
}

func (s *Server) decide(ctx context.Context, task *history.Task) error {
	// Keep the lease through the history read and user code. Stop renewal
	// before Finish, which rechecks ownership under the task row lock.
	done := make(chan struct{})
	renewed := make(chan error, 1)
	go func() { renewed <- s.renewDecision(ctx, task.Lease, done) }()
	event, err := s.replay(ctx, task)
	close(done)
	if leaseErr := <-renewed; leaseErr != nil {
		return leaseErr
	}
	if err != nil {
		return err
	}
	if event == nil {
		return errors.New("decision task points to a waiting or closed workflow")
	}
	// Advance alone checks the history position. Here another coordinator
	// can reclaim this same position, so we must also check the attempt.
	return s.store.Finish(ctx, task.Lease, *event)
}

func (s *Server) replay(ctx context.Context, task *history.Task) (*history.Event, error) {
	h, err := s.store.Load(ctx, task.WorkflowID)
	if err != nil {
		return nil, err
	}
	if h.LastSeq() != task.Seq {
		return nil, history.ErrLeaseLost
	}
	return s.registry.Replay(h)
}

func (s *Server) renewDecision(ctx context.Context, lease history.Lease, done <-chan struct{}) error {
	tick := time.NewTicker(s.ttl / 3)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
			return nil
		case <-tick.C:
			if err := s.store.Renew(ctx, lease, s.ttl); err != nil {
				return err
			}
		}
	}
}
