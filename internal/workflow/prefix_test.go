package workflow

import (
	"bytes"
	"encoding/json"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"execengine/internal/history"
)

func FuzzReplayPrefixes(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0, 0, 0})
	// Exercise every four-call success/failure pattern even under go test.
	for mask := range 16 {
		seed := []byte{5, 1, 127, 3}
		for i := range seed {
			if mask&(1<<i) != 0 {
				seed[i] |= 128
			}
		}
		f.Add(seed)
	}

	var r Registry
	err := Register(&r, "sum", 1, func(c *Context, count int) (int, error) {
		total, source := 0, "primary"
		for range count {
			value, err := Activity[int](c, source, total)
			if err != nil {
				source = "backup"
				continue
			}
			total += value
			source = "primary"
		}
		return total, nil
	})
	if err != nil {
		f.Fatal(err)
	}

	f.Fuzz(func(t *testing.T, outcomes []byte) {
		// Replaying all prefixes takes quadratic work. The high bit denotes
		// a failed call. Other bytes are successful integer results.
		outcomes = outcomes[:min(len(outcomes), 16)]
		number := func(n int) json.RawMessage { return json.RawMessage(strconv.Itoa(n)) }
		var records []history.Record
		add := func(event history.Event) {
			seq := int64(len(records) + 1)
			records = append(records, history.Record{Seq: seq, RecordedAt: time.Unix(seq, 0), Event: event})
		}
		add(history.Event{Kind: history.WorkflowStarted, Name: "sum", Version: 1, Payload: number(len(outcomes))})
		sum := 0
		for i, b := range outcomes {
			source := "primary"
			if i > 0 && outcomes[i-1] >= 128 {
				source = "backup"
			}
			add(history.Event{Kind: history.ActivityScheduled, Name: source, Payload: number(sum)})
			seq := int64(len(records))
			if b >= 128 {
				add(history.Event{Kind: history.ActivityFailed, ScheduledSeq: seq, Payload: json.RawMessage(`"offline"`)})
			} else {
				sum += int(b)
				add(history.Event{Kind: history.ActivityCompleted, ScheduledSeq: seq, Payload: number(int(b))})
			}
		}
		add(history.Event{Kind: history.WorkflowCompleted, Payload: number(sum)})

		// Keep the full backing array visible to catch accidental appends
		// into a prefix, as well as mutations of individual payloads.
		input := slices.Clone(records)
		for i := range input {
			input[i].Payload = bytes.Clone(records[i].Payload)
		}
		for i, last := range records {
			h := history.History{ID: "sum-1", Events: input[:i+1]}
			var want *history.Event
			switch last.Kind {
			case history.ActivityScheduled:
				h.Status = history.Waiting
			case history.WorkflowCompleted:
				h.Status = history.Completed
			default:
				h.Status = history.Running
				want = &records[i+1].Event
			}
			got, err := r.Replay(h)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("prefix %d: got %+v, %v, want %+v", i+1, got, err, want)
			}
			if !reflect.DeepEqual(input, records) {
				t.Fatalf("replay of prefix %d mutated history", i+1)
			}
		}
	})
}
