package workflow

import (
	"bytes"
	"encoding/json"
	"fmt"

	"execengine/internal/history"
)

// Context belongs to one synchronous pass through a workflow. It deliberately
// has no database handle, activity handlers, clock or cancellation channel.
type Context struct {
	*cursor // Even a copy of the context must consume the same sequence.
}

type cursor struct {
	events []history.Record
	pos    int // index of the next record to consume
	stop   *interruption
}

// ActivityError is a recorded failure the workflow can handle like any Go error.
type ActivityError struct {
	Name         string
	ScheduledSeq int64
	Payload      json.RawMessage
}

func (e *ActivityError) Error() string {
	return fmt.Sprintf("activity %q at event %d failed: %s", e.Name, e.ScheduledSeq, e.Payload)
}

// Activity reuses a recorded outcome or suspends the workflow. Suspension is
// invisible to business error handling and never runs an activity handler.
func Activity[T any](c *Context, name string, input any) (T, error) {
	if c.stop != nil {
		panic(c.stop)
	}
	if !history.ValidName(name) {
		c.suspend(nil, fmt.Errorf("%w: invalid activity name", history.ErrInvalid))
	}
	payload, err := json.Marshal(input)
	if err != nil {
		c.suspend(nil, fmt.Errorf("%w: input to %q: %w", ErrCodec, name, err))
	}
	c.command(history.Event{Kind: history.ActivityScheduled, Name: name, Payload: payload})
	if c.pos == len(c.events) {
		// The schedule is already durable. Only an outcome can make progress.
		c.suspend(nil, nil)
	}

	// History validation guarantees that this outcome refers to our schedule.
	outcome := c.events[c.pos]
	c.pos++
	if outcome.Kind == history.ActivityFailed {
		var zero T
		return zero, &ActivityError{name, outcome.ScheduledSeq, bytes.Clone(outcome.Payload)}
	}
	value, err := decode[T](outcome.Payload)
	if err != nil {
		c.suspend(nil, fmt.Errorf("result of %q at event %d: %w", name, outcome.Seq, err))
	}
	return value, nil
}

// command compares both calls and returns. This catches an early return, an
// extra call, and a changed result even when all activity calls still match.
func (c *cursor) command(proposed history.Event) {
	if c.pos == len(c.events) {
		c.suspend(&proposed, nil)
	}
	record := c.events[c.pos]
	if record.Kind != proposed.Kind || record.Name != proposed.Name {
		c.suspend(nil, fmt.Errorf("%w at event %d: recorded %s, proposed %s",
			ErrNondeterminism, record.Seq, describe(record.Event), describe(proposed)))
	}
	if !bytes.Equal(record.Payload, proposed.Payload) {
		c.suspend(nil, fmt.Errorf("%w at event %d: %s payload changed",
			ErrNondeterminism, record.Seq, describe(proposed)))
	}
	c.pos++
}

func describe(e history.Event) string {
	if e.Name != "" {
		return fmt.Sprintf("%s %q", e.Kind, e.Name)
	}
	return string(e.Kind)
}

// A private panic unwinds ordinary Go calls without asking every caller to
// propagate a special "waiting" error. The first interruption is sticky, even
// if workflow code accidentally recovers it or calls Activity from a defer.
type interruption struct {
	next *history.Event
	err  error
}

func (c *cursor) suspend(next *history.Event, err error) {
	if c.stop == nil {
		c.stop = &interruption{next, err}
	}
	panic(c.stop)
}

// Replay is read-only. It proposes at most one event. A nil event without
// an error means the workflow is waiting or its terminal result matched.
func (r *Registry) Replay(h history.History) (next *history.Event, err error) {
	if err := h.Validate(); err != nil {
		return nil, err
	}
	start := h.Events[0]
	def := r.lookup(start.Name, start.Version)
	if def == nil {
		return nil, fmt.Errorf("workflow %q: %w: %q v%d", h.ID, ErrNotRegistered, start.Name, start.Version)
	}
	run := &cursor{events: h.Events, pos: 1}
	defer func() {
		if v := recover(); v != nil && (run.stop == nil || v != run.stop) {
			next, err = nil, fmt.Errorf("%w: %v", ErrWorkflowPanic, v)
		} else if run.stop != nil {
			next, err = run.stop.next, run.stop.err
		}
		if err != nil {
			err = fmt.Errorf("workflow %q (%s v%d): %w", h.ID, start.Name, start.Version, err)
		}
	}()
	terminal, err := def.run(&Context{run}, start.Payload)
	if err != nil {
		return nil, err
	}
	run.command(terminal)
	return nil, nil
}
