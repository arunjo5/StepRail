package workflow

import (
	"context"
	"fmt"

	"execengine/internal/history"
)

// Store is the persistence boundary needed by a workflow decision.
type Store interface {
	Load(context.Context, string) (history.History, error)
	Append(context.Context, string, int64, ...history.Event) error
}

// Advance commits a single decision against the exact snapshot used for replay.
// A competing writer may have advanced the history. Return its conflict so the
// caller can replay a fresh snapshot, never reuse the stale decision.
func (r *Registry) Advance(ctx context.Context, s Store, id string) (*history.Event, error) {
	h, err := s.Load(ctx, id)
	if err != nil {
		return nil, err
	}
	if h.ID != id {
		return nil, fmt.Errorf("%w: requested workflow %q, got %q", history.ErrInvalid, id, h.ID)
	}
	next, err := r.Replay(h)
	if err != nil || next == nil {
		return nil, err
	}
	if err := s.Append(ctx, id, h.LastSeq(), *next); err != nil {
		return nil, err
	}
	return next, nil
}
