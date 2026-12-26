package history

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestTransitionMatrix(t *testing.T) {
	// Explicitly list every legal edge. All other combinations, including
	// every possible event after a terminal state, must be rejected.
	edges := map[Status]map[Kind]Status{
		"": {WorkflowStarted: Running},
		Running: {
			ActivityScheduled: Waiting,
			TimerStarted:      Sleeping,
			WorkflowCompleted: Completed,
			WorkflowFailed:    Failed,
		},
		Waiting: {
			ActivityCompleted: Running,
			ActivityFailed:    Running,
			ActivityTimedOut:  Running,
		},
		Sleeping:  {TimerFired: Running},
		Completed: {},
		Failed:    {},
	}
	for from, allowed := range edges {
		seq := int64(2)
		if from == "" {
			seq = 0
		}
		for _, e := range []Event{
			{Kind: WorkflowStarted, Name: "payment", Version: 1},
			{Kind: ActivityScheduled, Name: "post"},
			{Kind: ActivityCompleted, ScheduledSeq: 2},
			{Kind: ActivityFailed, ScheduledSeq: 2},
			{Kind: ActivityTimedOut, ScheduledSeq: 2},
			{Kind: TimerStarted, Delay: time.Second},
			{Kind: TimerFired, ScheduledSeq: 2},
			{Kind: WorkflowCompleted},
			{Kind: WorkflowFailed},
		} {
			e.Payload = json.RawMessage("null")
			got, err := transition(from, seq, e)
			if want, ok := allowed[e.Kind]; ok {
				if err != nil || got != want {
					t.Errorf("%q + %s = %q, %v, want %q", from, e.Kind, got, err, want)
				}
			} else if !errors.Is(err, ErrTransition) {
				t.Errorf("%q + %s: got %v, want ErrTransition", from, e.Kind, err)
			}
		}
	}
}

func TestMalformedEvents(t *testing.T) {
	data := json.RawMessage("{}")
	for _, e := range []Event{
		{Kind: "unknown", Payload: data},
		{Kind: WorkflowStarted, Name: " ", Version: 1, Payload: data},
		{Kind: WorkflowStarted, Name: "payment", Version: 0, Payload: data},
		{Kind: ActivityScheduled, Name: "post\x00", Payload: data},
		{Kind: ActivityScheduled, Name: "post", Version: 1, Payload: data},
		{Kind: ActivityScheduled, Name: "post", FirstScheduledSeq: 1, Payload: data},
		{Kind: ActivityScheduled, Name: "post", Delay: time.Second, Payload: data},
		{Kind: ActivityScheduled, Name: "post", Options: ActivityOptions{MaxAttempts: -1}, Payload: data},
		{Kind: ActivityScheduled, Name: "post", Options: ActivityOptions{Timeout: time.Microsecond}, Payload: data},
		{Kind: ActivityScheduled, Name: "post", Options: ActivityOptions{MaxAttempts: 1, MaxBackoff: time.Second}, Payload: data},
		{Kind: ActivityScheduled, Name: "post", Options: ActivityOptions{MaxAttempts: 2, InitialBackoff: time.Minute, MaxBackoff: time.Second}, Payload: data},
		{Kind: TimerStarted, Delay: time.Second, Payload: data},
		{Kind: TimerStarted, Delay: time.Microsecond, Payload: json.RawMessage("null")},
		{Kind: TimerFired, ScheduledSeq: 2, Payload: data},
		{Kind: ActivityTimedOut, ScheduledSeq: 2, Payload: data},
		{Kind: WorkflowCompleted, Payload: data, Options: ActivityOptions{Timeout: time.Second}},
		{Kind: ActivityCompleted, ScheduledSeq: 0, Payload: data},
		{Kind: ActivityFailed, ScheduledSeq: -1, Payload: data},
		{Kind: WorkflowFailed, ScheduledSeq: 1, Payload: data},
		{Kind: WorkflowCompleted},
		{Kind: WorkflowCompleted, Payload: json.RawMessage("{")},
		{Kind: WorkflowCompleted, Payload: json.RawMessage{'"', 0xff, '"'}},
	} {
		if err := e.validate(); !errors.Is(err, ErrInvalid) {
			t.Errorf("%+v: got %v, want ErrInvalid", e, err)
		}
	}
}
