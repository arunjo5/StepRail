package main

import (
	"encoding/json"
	"testing"
	"time"

	"execengine/examples/payment"
	"execengine/internal/history"
	"execengine/internal/ledger"
	"execengine/internal/workflow"
)

// Drive the actual saga with scripted activity replies, independent of purchaseTrace.
func purchaseHistory(t *testing.T, soldOut bool) (history.History, []byte) {
	t.Helper()
	order := payment.Order{Transfer: ledger.Transfer{
		From: "11111111-1111-1111-1111-111111111111", To: "22222222-2222-2222-2222-222222222222", Cents: 2500,
	}, SoldOut: soldOut}
	input, err := json.Marshal(order)
	if err != nil {
		t.Fatal(err)
	}
	var registry workflow.Registry
	if err := workflow.Register(&registry, "purchase", 1, payment.Saga); err != nil {
		t.Fatal(err)
	}
	h := history.History{ID: "test", Status: history.Running, Events: []history.Record{
		{Seq: 1, Event: history.Event{Kind: history.WorkflowStarted, Name: "purchase", Version: 1, Payload: input}},
	}}
	replies := []string{`{"state":"committed","id":"33333333-3333-3333-3333-333333333333"}`, `"accepted"`}
	if soldOut {
		replies[1] = `"sold_out"`
		replies = append(replies, `{"state":"committed","id":"44444444-4444-4444-4444-444444444444"}`)
	}
	for _, reply := range replies {
		cmd, err := registry.Replay(h)
		if err != nil || cmd == nil || cmd.Kind != history.ActivityScheduled {
			t.Fatalf("schedule: %+v, %v", cmd, err)
		}
		seq := h.LastSeq() + 1
		h.Events = append(h.Events, history.Record{Seq: seq, Event: *cmd},
			history.Record{Seq: seq + 1, Event: history.Event{Kind: history.ActivityCompleted,
				ScheduledSeq: seq, Payload: json.RawMessage(reply)}})
	}
	done, err := registry.Replay(h)
	if err != nil || done == nil || done.Kind != history.WorkflowCompleted {
		t.Fatalf("completion: %+v, %v", done, err)
	}
	h.Events = append(h.Events, history.Record{Seq: h.LastSeq() + 1, Event: *done})
	h.Status = history.Completed
	return h, input
}

func TestCheckEveryPurchasePrefix(t *testing.T) {
	for _, soldOut := range []bool{false, true} {
		h, input := purchaseHistory(t, soldOut)
		for i, record := range h.Events {
			p := history.History{ID: h.ID, Events: h.Events[:i+1], Status: history.Running}
			if record.Kind == history.ActivityScheduled {
				p.Status = history.Waiting
			} else if i+1 == len(h.Events) {
				p.Status = history.Completed
			}
			if err := checkHistory(p, input, i+1); err != nil {
				t.Fatalf("sold_out=%t, event %d: %v", soldOut, i+1, err)
			}
		}
		if checkHistory(h, input, len(h.Events)-1) == nil {
			t.Fatal("accepted the wrong kill boundary")
		}
		h.Status = history.Running
		if checkHistory(h, input, len(h.Events)) == nil {
			t.Fatal("accepted wrong status")
		}
	}
}

func TestRejectValidButIncorrectPurchaseHistory(t *testing.T) {
	for name, mutate := range map[string]func([]history.Record){
		"wrong start":        func(r []history.Record) { r[0].Version++ },
		"wrong order":        func(r []history.Record) { r[0].Payload = json.RawMessage(`{}`) },
		"changed timeout":    func(r []history.Record) { r[1].Options.Timeout += time.Second },
		"malformed receipt":  func(r []history.Record) { r[2].Payload = json.RawMessage(`{"state":"committed","id":"bad"}`) },
		"failed activity":    func(r []history.Record) { r[2].Kind = history.ActivityFailed },
		"wrong activity":     func(r []history.Record) { r[3].Name = "ledger.post" },
		"wrong decision":     func(r []history.Record) { r[4].Payload = json.RawMessage(`"accepted"`) },
		"wrong reversal":     func(r []history.Record) { r[5].Payload = r[1].Payload },
		"reused ID":          func(r []history.Record) { r[6].Payload = r[2].Payload },
		"wrong compensation": func(r []history.Record) { r[7].Payload = json.RawMessage(`{"status":"paid"}`) },
	} {
		t.Run(name, func(t *testing.T) {
			h, input := purchaseHistory(t, true)
			mutate(h.Events)
			if err := h.Validate(); err != nil {
				t.Fatalf("invalid fixture: %v", err)
			}
			if checkHistory(h, input, len(h.Events)) == nil {
				t.Fatal("accepted incorrect purchase history")
			}
		})
	}
}

func TestRejectReplayableButWrongDecision(t *testing.T) {
	// The item sold out, but a buggy worker accepted the order. The resulting
	// paid receipt is perfectly consistent with the *recorded* decision.
	h, input := purchaseHistory(t, true)
	paid, _ := purchaseHistory(t, false)
	h.Events = append(h.Events[:4], paid.Events[4:]...)
	var registry workflow.Registry
	if err := workflow.Register(&registry, "purchase", 1, payment.Saga); err != nil {
		t.Fatal(err)
	}
	if got, err := registry.Replay(h); err != nil || got != nil {
		t.Fatalf("expected successful replay, got %+v, %v", got, err)
	}
	if checkHistory(h, input, len(h.Events)) == nil {
		t.Fatal("accepted an unrefunded sold-out order")
	}
}
