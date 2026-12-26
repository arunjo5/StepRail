package workflow

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	"execengine/internal/history"
)

// Sleep suspends until the matching TimerFired event is in history. The
// workflow records only a duration and never consults the wall clock.
func Sleep(c *Context, d time.Duration) {
	if !history.ValidDuration(d) {
		c.suspend(nil, fmt.Errorf("%w: sleep requires a positive whole number of milliseconds", history.ErrInvalid))
	}
	c.await(history.Event{Kind: history.TimerStarted, Delay: d, Payload: json.RawMessage("null")})
}

// ActivityOptions is recorded in every schedule. Its zero value gives one
// attempt without a timeout. A timeout includes time waiting for a worker.
type ActivityOptions = history.ActivityOptions

// ActivityError is a recorded failure the workflow can handle like any Go error.
type ActivityError struct {
	Name         string
	ScheduledSeq int64
	Payload      json.RawMessage
}

func (e *ActivityError) Error() string {
	return fmt.Sprintf("activity %q at event %d failed: %s", e.Name, e.ScheduledSeq, e.Payload)
}

// ActivityTimeoutError means the last attempt's deadline elapsed without a
// recorded outcome. The activity may still have produced an external effect.
type ActivityTimeoutError struct {
	Name         string
	ScheduledSeq int64
	Timeout      time.Duration
}

func (e *ActivityTimeoutError) Error() string {
	return fmt.Sprintf("activity %q at event %d timed out after %s", e.Name, e.ScheduledSeq, e.Timeout)
}

// Activity reuses a recorded outcome or suspends the workflow. Suspension is
// invisible to business error handling and never runs an activity handler.
func Activity[T any](c *Context, name string, input any) (T, error) {
	return ActivityWithOptions[T](c, name, input, ActivityOptions{})
}

// ActivityWithOptions retries recorded failures and timeouts with durable
// timers. Lease redelivery has no outcome in history and uses no retry budget.
func ActivityWithOptions[T any](c *Context, name string, input any, opts ActivityOptions) (T, error) {
	if c.stop != nil {
		panic(c.stop)
	}
	if !history.ValidName(name) {
		c.suspend(nil, fmt.Errorf("%w: invalid activity name", history.ErrInvalid))
	}
	if err := opts.Validate(); err != nil {
		c.suspend(nil, err)
	}
	payload, err := json.Marshal(input)
	if err != nil {
		c.suspend(nil, fmt.Errorf("%w: input to %q: %w", ErrCodec, name, err))
	}

	schedule := history.Event{Kind: history.ActivityScheduled, Name: name, Payload: payload, Options: opts}
	firstSeq := int64(c.pos + 1)
	delay := opts.InitialBackoff
	for attempt := 1; ; attempt++ {
		outcome := c.await(schedule)
		if outcome.Kind == history.ActivityCompleted {
			value, err := decode[T](outcome.Payload)
			if err != nil {
				c.suspend(nil, fmt.Errorf("result of %q at event %d: %w", name, outcome.Seq, err))
			}
			return value, nil
		}
		if attempt >= opts.MaxAttempts {
			var zero T
			if outcome.Kind == history.ActivityTimedOut {
				return zero, &ActivityTimeoutError{name, outcome.ScheduledSeq, opts.Timeout}
			}
			return zero, &ActivityError{name, outcome.ScheduledSeq, bytes.Clone(outcome.Payload)}
		}

		Sleep(c, delay)
		schedule.FirstScheduledSeq = firstSeq
		// Cap the increment before adding so even a near-limit duration cannot overflow.
		delay += min(delay, opts.MaxBackoff-delay)
	}
}
