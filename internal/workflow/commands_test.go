package workflow

import (
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"execengine/internal/history"
)

func delayedPayment(c *Context, cents int, opts ActivityOptions) (string, error) {
	Sleep(c, time.Hour)
	return ActivityWithOptions[string](c, "post", cents, opts)
}

// Build a stream independently of the replay code, including a standalone
// sleep before the first schedule. Each supplied delay follows a timeout or
// failure. This keeps the expected backoff sequence explicit in each test.
func retryHistory(opts ActivityOptions, delays ...time.Duration) history.History {
	h := history.History{ID: "pay-7", Status: history.Completed}
	add := func(e history.Event) {
		if e.Payload == nil {
			e.Payload = json.RawMessage("null")
		}
		h.Events = append(h.Events, history.Record{Seq: h.LastSeq() + 1, Event: e})
	}
	add(history.Event{Kind: history.WorkflowStarted, Name: "pay", Version: 1, Payload: json.RawMessage("2500")})
	add(history.Event{Kind: history.TimerStarted, Delay: time.Hour})
	add(history.Event{Kind: history.TimerFired, ScheduledSeq: 2})
	schedule := history.Event{Kind: history.ActivityScheduled, Name: "post", Payload: json.RawMessage("2500"), Options: opts}
	add(schedule)
	for i, delay := range delays {
		if i%2 == 0 {
			add(history.Event{Kind: history.ActivityTimedOut, ScheduledSeq: h.LastSeq()})
		} else {
			add(history.Event{Kind: history.ActivityFailed, ScheduledSeq: h.LastSeq(), Payload: json.RawMessage(`"busy"`)})
		}
		add(history.Event{Kind: history.TimerStarted, Delay: delay})
		add(history.Event{Kind: history.TimerFired, ScheduledSeq: h.LastSeq()})
		schedule.FirstScheduledSeq = 4
		add(schedule)
	}
	add(history.Event{Kind: history.ActivityCompleted, ScheduledSeq: h.LastSeq(), Payload: json.RawMessage(`"receipt"`)})
	add(history.Event{Kind: history.WorkflowCompleted, Payload: json.RawMessage(`"receipt"`)})
	return h
}

func TestReplayRetryPrefixes(t *testing.T) {
	const ms = time.Millisecond
	maxDelay := time.Duration(math.MaxInt64).Truncate(ms)
	for _, delays := range [][]time.Duration{
		{2 * ms, 4 * ms, 5 * ms, 5 * ms},
		{maxDelay - ms, maxDelay, maxDelay}, // doubling directly would overflow
	} {
		opts := ActivityOptions{
			Timeout: time.Second, MaxAttempts: len(delays) + 1,
			InitialBackoff: delays[0], MaxBackoff: delays[len(delays)-1],
		}
		var r Registry
		if err := Register(&r, "pay", 1, func(c *Context, cents int) (string, error) {
			return delayedPayment(c, cents, opts)
		}); err != nil {
			t.Fatal(err)
		}
		h := retryHistory(opts, delays...)
		for i, last := range h.Events {
			prefix := h
			prefix.Events = h.Events[:i+1]
			var want *history.Event
			switch last.Kind {
			case history.TimerStarted:
				prefix.Status = history.Sleeping
			case history.ActivityScheduled:
				prefix.Status = history.Waiting
			case history.WorkflowCompleted:
				prefix.Status = history.Completed
			default:
				prefix.Status = history.Running
				want = &h.Events[i+1].Event
			}
			if got, err := r.Replay(prefix); err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("after event %d: got %+v, %v, want %+v", last.Seq, got, err, want)
			}
		}
		if !reflect.DeepEqual(h, retryHistory(opts, delays...)) {
			t.Fatal("replay mutated the original stream")
		}
	}
}

func TestExhaustedRetriesReturnLastOutcome(t *testing.T) {
	opts := ActivityOptions{Timeout: time.Second, MaxAttempts: 2, InitialBackoff: time.Second, MaxBackoff: time.Minute}
	for _, kind := range []history.Kind{history.ActivityTimedOut, history.ActivityFailed} {
		t.Run(string(kind), func(t *testing.T) {
			h := retryHistory(opts, time.Second)
			h.Events, h.Status = h.Events[:9], history.Running
			h.Events[8].Kind, h.Events[8].Payload = kind, json.RawMessage("null")
			if kind == history.ActivityFailed {
				h.Events[8].Payload = json.RawMessage(`"declined"`)
			}
			var r Registry
			err := Register(&r, "pay", 1, func(c *Context, cents int) (string, error) {
				value, err := delayedPayment(c, cents, opts)
				var timeout *ActivityTimeoutError
				var failure *ActivityError
				if value != "" {
					t.Fatalf("failed payment returned %q", value)
				}
				if kind == history.ActivityTimedOut {
					if !errors.As(err, &timeout) || timeout.Name != "post" || timeout.ScheduledSeq != 8 || timeout.Timeout != time.Second {
						t.Fatalf("unexpected timeout: %v", err)
					}
				} else if !errors.As(err, &failure) || failure.Name != "post" || failure.ScheduledSeq != 8 || string(failure.Payload) != `"declined"` {
					t.Fatalf("unexpected failure: %v", err)
				}
				return "handled", nil
			})
			if err != nil {
				t.Fatal(err)
			}
			got, err := r.Replay(h)
			if err != nil || got == nil || got.Kind != history.WorkflowCompleted || string(got.Payload) != `"handled"` {
				t.Fatalf("expected workflow to handle exhausted retries, got %+v, %v", got, err)
			}
		})
	}
}

func TestRetryAndIdenticalNextCallHaveDistinctIdentities(t *testing.T) {
	opts := ActivityOptions{Timeout: time.Second, MaxAttempts: 3, InitialBackoff: time.Second, MaxBackoff: time.Minute}
	h := retryHistory(opts, time.Second)
	h.Events, h.Status = h.Events[:9], history.Running // successful second attempt
	var r Registry
	err := Register(&r, "pay", 1, func(c *Context, cents int) (string, error) {
		if _, err := delayedPayment(c, cents, opts); err != nil {
			return "", err
		}
		return ActivityWithOptions[string](c, "post", cents, opts)
	})
	if err != nil {
		t.Fatal(err)
	}
	// A fresh call has no pointer to the earlier schedule, even with the
	// exact same name, input and policy and one retry left in that policy.
	if got, err := r.Replay(h); err != nil || !reflect.DeepEqual(got, &h.Events[3].Event) {
		t.Fatalf("expected a new post, got %+v, %v", got, err)
	}
	h.Events[7].FirstScheduledSeq = 0
	got, err := r.Replay(h)
	if got != nil || !errors.Is(err, ErrNondeterminism) || !strings.Contains(err.Error(), "event 8") {
		t.Fatalf("retry with a different identity produced %+v, %v", got, err)
	}
}

func TestReplayPinsDelayAndPolicyBeforeOutcome(t *testing.T) {
	opts := ActivityOptions{Timeout: time.Second, MaxAttempts: 3, InitialBackoff: time.Second, MaxBackoff: time.Minute}
	h := retryHistory(opts)
	h.Events, h.Status = h.Events[:4], history.Waiting
	for _, tc := range []struct {
		at     string
		change func(*time.Duration, *ActivityOptions)
	}{
		{"event 2", func(d *time.Duration, _ *ActivityOptions) { *d += time.Millisecond }},
		{"event 4", func(_ *time.Duration, o *ActivityOptions) { o.Timeout += time.Millisecond }},
		{"event 4", func(_ *time.Duration, o *ActivityOptions) { o.MaxAttempts++ }},
		{"event 4", func(_ *time.Duration, o *ActivityOptions) { o.InitialBackoff += time.Millisecond }},
		{"event 4", func(_ *time.Duration, o *ActivityOptions) { o.MaxBackoff += time.Millisecond }},
	} {
		delay, changed := time.Hour, opts
		tc.change(&delay, &changed)
		var r Registry
		err := Register(&r, "pay", 1, func(c *Context, cents int) (string, error) {
			Sleep(c, delay)
			return ActivityWithOptions[string](c, "post", cents, changed)
		})
		if err != nil {
			t.Fatal(err)
		}
		got, err := r.Replay(h)
		if got != nil || !errors.Is(err, ErrNondeterminism) || !strings.Contains(err.Error(), tc.at) {
			t.Fatalf("delay %v, options %+v: got %+v, %v, want mismatch at %s", delay, changed, got, err, tc.at)
		}
	}
}

func TestInvalidTimingCannotBecomeBusinessOutcome(t *testing.T) {
	h := paymentHistory()
	h.Events, h.Status = h.Events[:1], history.Running
	for _, invalid := range []func(*Context){
		func(c *Context) { Sleep(c, 0) },
		func(c *Context) { Sleep(c, time.Microsecond) },
		func(c *Context) { Sleep(c, -time.Second) },
		func(c *Context) {
			_, _ = ActivityWithOptions[int](c, "post", 1, ActivityOptions{Timeout: -time.Second})
		},
		func(c *Context) { _, _ = ActivityWithOptions[int](c, "post", 1, ActivityOptions{MaxAttempts: 2}) },
	} {
		var r Registry
		err := Register(&r, "pay", 1, func(c *Context, _ int) (int, error) {
			defer func() { _ = recover() }()
			invalid(c)
			return 0, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if got, err := r.Replay(h); got != nil || !errors.Is(err, history.ErrInvalid) {
			t.Fatalf("invalid timing produced %+v, %v", got, err)
		}
	}
}
