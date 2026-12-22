package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"execengine/internal/history"
	"execengine/internal/testdb"
)

// Pause one caller after its real database read. Both callers decide from
// the same prefix, but the other caller commits before this one can append.
type pausedReader struct {
	*history.Store
	once            sync.Once
	loaded, release chan struct{}
}

func (s *pausedReader) Load(ctx context.Context, id string) (history.History, error) {
	h, err := s.Store.Load(ctx, id)
	s.once.Do(func() {
		close(s.loaded)
		select {
		case <-s.release:
		case <-ctx.Done():
		}
	})
	return h, err
}

func TestConcurrentAdvance(t *testing.T) {
	s := history.New(testdb.Pool(t))
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var r Registry
	err := Register(&r, "payment", 1, func(c *Context, cents int64) (string, error) {
		return Activity[string](c, "post", cents)
	})
	if err != nil {
		t.Fatal(err)
	}
	const id = "race"
	input := json.RawMessage("9007199254740993")
	if err := s.Start(ctx, id, "payment", 1, input); err != nil {
		t.Fatal(err)
	}
	result := json.RawMessage(`"receipt-7"`)
	for i, want := range []history.Event{
		{Kind: history.ActivityScheduled, Name: "post", Payload: input},
		{Kind: history.WorkflowCompleted, Payload: result},
	} {
		if i == 1 {
			outcome := history.Event{Kind: history.ActivityCompleted, ScheduledSeq: 2, Payload: result}
			if err := s.Append(ctx, id, 2, outcome); err != nil {
				t.Fatal(err)
			}
		}
		slow := &pausedReader{Store: s, loaded: make(chan struct{}), release: make(chan struct{})}
		done := make(chan struct{})
		var late *history.Event
		var lateErr error
		go func() {
			defer close(done)
			late, lateErr = r.Advance(ctx, slow, id)
		}()
		select {
		case <-slow.loaded:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		winner, err := r.Advance(ctx, s, id)
		close(slow.release)
		select {
		case <-done:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if err != nil || !reflect.DeepEqual(winner, &want) {
			t.Fatalf("winner returned %+v, %v, want %+v", winner, err, want)
		}
		if late != nil || !errors.Is(lateErr, history.ErrConflict) {
			t.Fatalf("stale caller returned %+v, %v, want nil and conflict", late, lateErr)
		}
		h, err := s.Load(ctx, id)
		seq := 2 * (i + 1)
		if err != nil || len(h.Events) != seq || !reflect.DeepEqual(h.Events[seq-1].Event, want) {
			t.Fatalf("expected one committed %s at %d, got %+v, %v", want.Kind, seq, h, err)
		}
	}
}

func TestAdvancePinnedVersion(t *testing.T) {
	s := history.New(testdb.Pool(t))
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	v1 := func(c *Context, cents int64) (string, error) { return Activity[string](c, "post", cents) }
	v2 := func(c *Context, cents int64) (string, error) { return Activity[string](c, "reserve", cents) }
	var both, missing, changed, broken Registry
	for _, err := range []error{
		Register(&both, "payment", 1, v1),
		Register(&both, "payment", 2, v2),
		Register(&missing, "payment", 2, v2),
		Register(&changed, "payment", 1, v2),
		Register(&broken, "payment", 1, func(*Context, int64) (string, error) { panic("bad deployment") }),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	for version, name := range []string{"post", "reserve"} {
		if err := s.Start(ctx, name, "payment", version+1, json.RawMessage("125")); err != nil {
			t.Fatal(err)
		}
		e, err := both.Advance(ctx, s, name)
		if err != nil || e == nil || e.Kind != history.ActivityScheduled || e.Name != name {
			t.Fatalf("version %d scheduled %+v, %v, want %s", version+1, e, err, name)
		}
	}

	// The same deployment checks apply to live and closed executions.
	const id = "post"
	for _, status := range []history.Status{history.Waiting, history.Running, history.Completed} {
		switch status {
		case history.Running:
			outcome := history.Event{Kind: history.ActivityCompleted, ScheduledSeq: 2, Payload: json.RawMessage(`"ok"`)}
			if err := s.Append(ctx, id, 2, outcome); err != nil {
				t.Fatal(err)
			}
		case history.Completed:
			if _, err := both.Advance(ctx, s, id); err != nil {
				t.Fatal(err)
			}
		}
		before, err := s.Load(ctx, id)
		if err != nil || before.Status != status {
			t.Fatalf("expected %s history, got %+v, %v", status, before, err)
		}
		for _, tc := range []struct {
			registry *Registry
			want     error
		}{
			{&both, nil},
			{&missing, ErrNotRegistered},
			{&changed, ErrNondeterminism},
			{&broken, ErrWorkflowPanic},
		} {
			if status == history.Running && tc.want == nil {
				continue // Correct code would commit the result here.
			}
			e, err := tc.registry.Advance(ctx, s, id)
			if e != nil || !errors.Is(err, tc.want) {
				t.Fatalf("%s replay returned %+v, %v, want nil and %v", status, e, err, tc.want)
			}
			if after, err := s.Load(ctx, id); err != nil || !reflect.DeepEqual(after, before) {
				t.Fatalf("%s replay (%v) modified history: %+v, %v", status, tc.want, after, err)
			}
		}
	}
}
