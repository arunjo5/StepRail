package coordinator

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"execengine/internal/history"
)

// Run drains durable workflow decisions one at a time.
func (s *Server) Run(ctx context.Context) error {
	return s.RunWithConcurrency(ctx, 1)
}

// ValidateDecisionConcurrency bounds the number of concurrent database pollers.
func ValidateDecisionConcurrency(n int) error {
	if n < 1 || n > 64 {
		return errors.New("decisions must be between 1 and 64")
	}
	return nil
}

// RunWithConcurrency starts n decision loops and one deadline scanner.
// Each loop claims only when free to replay. The lease attempt fences stale
// writers even if a different loop on this same coordinator reclaims a task.
func (s *Server) RunWithConcurrency(ctx context.Context, n int) error {
	if err := ValidateDecisionConcurrency(n); err != nil {
		return err
	}
	var wg sync.WaitGroup
	wg.Go(func() { s.runDeadlines(ctx) })
	for range n {
		wg.Go(func() { s.runDecisions(ctx) })
	}
	wg.Wait()
	return nil
}

// A failed replay keeps its lease until expiry so one broken workflow
// cannot immediately monopolize the next claim.
func (s *Server) runDecisions(ctx context.Context) {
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
}

// Scan immediately after a restart and independently of replay. A slow
// workflow cannot delay the recording of timeouts for other executions.
// The ticker only requests a scan. PostgreSQL decides what is due.
func (s *Server) runDeadlines(ctx context.Context) {
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for ctx.Err() == nil {
		n, err := s.store.FireDue(ctx)
		if err != nil && ctx.Err() == nil {
			slog.Error("deadline scan failed", "error", err)
		}
		if n > 0 {
			s.notify()
			continue // Drain any remaining batches before waiting.
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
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
