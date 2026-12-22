package workflow

import (
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"

	"execengine/internal/history"
)

func paymentHistory() history.History {
	return history.History{
		ID: "order-7", Status: history.Completed,
		Events: []history.Record{
			{Seq: 1, Event: history.Event{Kind: history.WorkflowStarted, Name: "pay", Version: 1, Payload: json.RawMessage("2500")}},
			{Seq: 2, Event: history.Event{Kind: history.ActivityScheduled, Name: "authorize", Payload: json.RawMessage("2500")}},
			{Seq: 3, Event: history.Event{Kind: history.ActivityCompleted, ScheduledSeq: 2, Payload: json.RawMessage(`"auth-1"`)}},
			{Seq: 4, Event: history.Event{Kind: history.WorkflowCompleted, Payload: json.RawMessage(`"auth-1"`)}},
		},
	}
}

func authorize(c *Context, cents int) (string, error) {
	return Activity[string](c, "authorize", cents)
}

func TestReplayDetectsFirstDivergence(t *testing.T) {
	for _, tc := range []struct {
		name, at string
		run      func(*Context, int) (string, error)
	}{
		{"changed name", "event 2", func(c *Context, cents int) (string, error) {
			return Activity[string](c, "capture", cents)
		}},
		{"changed amount", "event 2", func(c *Context, cents int) (string, error) {
			return authorize(c, cents+1)
		}},
		{"early return", "event 2", func(*Context, int) (string, error) { return "auth-1", nil }},
		{"extra call", "event 4", func(c *Context, cents int) (string, error) {
			_, _ = authorize(c, cents)
			return authorize(c, cents)
		}},
		{"changed result", "event 4", func(c *Context, cents int) (string, error) {
			auth, err := authorize(c, cents)
			return auth + "!", err
		}},
		{"changed terminal kind", "event 4", func(c *Context, cents int) (string, error) {
			auth, _ := authorize(c, cents)
			return "", errors.New(auth)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r Registry
			if err := Register(&r, "pay", 1, tc.run); err != nil {
				t.Fatal(err)
			}
			got, err := r.Replay(paymentHistory())
			if got != nil || !errors.Is(err, ErrNondeterminism) || !strings.Contains(err.Error(), tc.at) {
				t.Fatalf("got %+v, %v, want divergence at %s", got, err, tc.at)
			}
			if strings.Contains(err.Error(), "2500") || strings.Contains(err.Error(), "auth-1") {
				t.Fatalf("mismatch included payload: %v", err)
			}
		})
	}
}

func TestReplayRecordedFailure(t *testing.T) {
	h := paymentHistory()
	h.Events = h.Events[:3]
	h.Status = history.Running
	h.Events[2].Kind = history.ActivityFailed
	h.Events[2].Payload = json.RawMessage(`{"code":"declined"}`)
	var r Registry
	err := Register(&r, "pay", 1, func(c *Context, cents int) (string, error) {
		_, err := authorize(c, cents)
		var failure *ActivityError
		if !errors.As(err, &failure) || failure.Name != "authorize" || failure.ScheduledSeq != 2 ||
			string(failure.Payload) != `{"code":"declined"}` {
			t.Fatalf("wrong recorded failure: %v", err)
		}
		failure.Payload[0] = '!' // The workflow must never own history's bytes.
		return "", errors.New("payment declined")
	})
	if err != nil {
		t.Fatal(err)
	}
	next, err := r.Replay(h)
	want := history.Event{Kind: history.WorkflowFailed, Payload: json.RawMessage(`"payment declined"`)}
	if err != nil || !reflect.DeepEqual(next, &want) {
		t.Fatalf("got %+v, %v, want %+v", next, err, want)
	}
	h.Events = append(h.Events, history.Record{Seq: 4, Event: want})
	h.Status = history.Failed
	if next, err := r.Replay(h); err != nil || next != nil {
		t.Fatalf("replayed failure produced %+v, %v", next, err)
	}
	h.Events[3].Payload = json.RawMessage(`"other reason"`)
	if next, err := r.Replay(h); next != nil || !errors.Is(err, ErrNondeterminism) {
		t.Fatalf("changed failure went undetected: %+v, %v", next, err)
	}
}

func TestSuspensionCannotBecomeWorkflowFailure(t *testing.T) {
	var r Registry
	err := Register(&r, "pay", 1, func(c *Context, cents int) (out string, err error) {
		defer func() {
			if recover() != nil {
				err = errors.New("accidentally intercepted suspension")
			}
		}()
		return authorize(c, cents)
	})
	if err != nil {
		t.Fatal(err)
	}
	h := paymentHistory()
	first := h.Events[1].Event
	h.Events, h.Status = h.Events[:1], history.Running
	if got, err := r.Replay(h); err != nil || !reflect.DeepEqual(got, &first) {
		t.Fatalf("lost schedule: %+v, %v", got, err)
	}
	h.Events, h.Status = h.Events[:2], history.Waiting
	if got, err := r.Replay(h); err != nil || got != nil {
		t.Fatalf("waiting workflow produced %+v, %v", got, err)
	}
	h.Events[1].Name = "different"
	if got, err := r.Replay(h); got != nil || !errors.Is(err, ErrNondeterminism) {
		t.Fatalf("swallowed mismatch: %+v, %v", got, err)
	}
}

func TestReplayRejectsMalformedHistoryBeforeCallingCode(t *testing.T) {
	var r Registry
	called := false
	if err := Register(&r, "pay", 1, func(*Context, int) (string, error) {
		called = true
		return "", nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, corrupt := range []func(*history.History){
		func(h *history.History) { h.Events = nil },
		func(h *history.History) { h.Events[1].Seq = 5 },
		func(h *history.History) { h.Events[2].ScheduledSeq = 1 },
		func(h *history.History) { h.Events[3].Payload = nil },
		func(h *history.History) { h.Status = history.Running },
	} {
		h := paymentHistory()
		corrupt(&h)
		if got, err := r.Replay(h); err == nil || got != nil || called {
			t.Fatalf("malformed history reached workflow: got %+v, %v, called=%v", got, err, called)
		}
	}
}

func TestCodecErrorsDoNotBecomeBusinessOutcomes(t *testing.T) {
	var r, badInput, badOutput Registry
	for _, err := range []error{
		Register(&r, "pay", 1, authorize),
		Register(&badInput, "pay", 1, func(c *Context, _ int) (string, error) {
			return Activity[string](c, "authorize", math.NaN())
		}),
		Register(&badOutput, "pay", 1, func(*Context, int) (float64, error) { return math.Inf(1), nil }),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		reg   *Registry
		index int
		value string
	}{
		{&r, 0, "null"}, {&r, 0, "1.2"}, {&r, 2, "{}"},
		{&badInput, 0, "2500"}, {&badOutput, 0, "2500"},
	} {
		h := paymentHistory()
		h.Events[tc.index].Payload = json.RawMessage(tc.value)
		if got, err := tc.reg.Replay(h); got != nil || !errors.Is(err, ErrCodec) {
			t.Fatalf("codec error became a decision: %+v, %v", got, err)
		}
	}
}

func TestRegistrationCannotReplacePinnedCode(t *testing.T) {
	var r Registry
	if err := Register(&r, "pay", 1, authorize); err != nil {
		t.Fatal(err)
	}
	for _, err := range []error{
		Register(&r, "pay", 1, func(*Context, int) (string, error) { return "changed", nil }),
		Register(&r, " ", 1, authorize),
		Register(&r, "pay", 0, authorize),
		Register[int, string](&r, "pay", 2, nil),
	} {
		if err == nil {
			t.Fatal("invalid registration succeeded")
		}
	}
	if next, err := r.Replay(paymentHistory()); next != nil || err != nil {
		t.Fatalf("original code was replaced: %+v, %v", next, err)
	}
}

func TestContextCopySharesProgress(t *testing.T) {
	var r Registry
	err := Register(&r, "pay", 1, func(c *Context, cents int) (string, error) {
		local := *c
		return authorize(&local, cents)
	})
	if err != nil {
		t.Fatal(err)
	}
	h := paymentHistory()
	if got, err := r.Replay(h); err != nil || got != nil {
		t.Fatalf("duplicated replay cursor: %+v, %v", got, err)
	}
	h.Events[1].Payload = json.RawMessage("2501")
	if got, err := r.Replay(h); got != nil || !errors.Is(err, ErrNondeterminism) {
		t.Fatalf("lost divergence through a copy: %+v, %v", got, err)
	}
}

func TestPanicDuringSuspensionCannotScheduleWork(t *testing.T) {
	var r Registry
	err := Register(&r, "pay", 1, func(c *Context, cents int) (string, error) {
		defer func() { panic("bug during unwind") }()
		return authorize(c, cents)
	})
	if err != nil {
		t.Fatal(err)
	}
	h := paymentHistory()
	h.Events, h.Status = h.Events[:1], history.Running
	if got, err := r.Replay(h); got != nil || !errors.Is(err, ErrWorkflowPanic) {
		t.Fatalf("panic produced a decision: %+v, %v", got, err)
	}
}
