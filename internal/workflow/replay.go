package workflow

import (
	"bytes"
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

// await consumes a schedule and its matching outcome. History validation
// guarantees that the next event, if present, resolves this exact schedule.
func (c *cursor) await(schedule history.Event) history.Record {
	c.command(schedule)
	if c.pos == len(c.events) {
		// The schedule is already durable. Only an outcome can make progress.
		c.suspend(nil, nil)
	}
	outcome := c.events[c.pos]
	c.pos++
	return outcome
}

// command compares both calls and returns. This catches an early return, an
// extra call, and a changed result even when all activity calls still match.
func (c *cursor) command(proposed history.Event) {
	if c.stop != nil {
		panic(c.stop)
	}
	if c.pos == len(c.events) {
		c.suspend(&proposed, nil)
	}
	record := c.events[c.pos]
	if record.Kind != proposed.Kind || record.Name != proposed.Name {
		c.suspend(nil, fmt.Errorf("%w at event %d: recorded %s, proposed %s",
			ErrNondeterminism, record.Seq, describe(record.Event), describe(proposed)))
	}
	var changed string
	switch {
	case !bytes.Equal(record.Payload, proposed.Payload):
		changed = "payload"
	case record.Delay != proposed.Delay:
		changed = "delay"
	case record.Options != proposed.Options:
		changed = "options"
	case record.FirstScheduledSeq != proposed.FirstScheduledSeq:
		changed = "retry identity"
	}
	if changed != "" {
		c.suspend(nil, fmt.Errorf("%w at event %d: %s %s changed",
			ErrNondeterminism, record.Seq, describe(proposed), changed))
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
