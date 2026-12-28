package payment

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"execengine/internal/history"
	"execengine/internal/ledger"
	"execengine/internal/workflow"
)

const (
	buyer = "11111111-1111-1111-1111-111111111111"
	shop  = "22222222-2222-2222-2222-222222222222"
	txID  = "33333333-3333-3333-3333-333333333333"
	revID = "44444444-4444-4444-4444-444444444444"

	// Deliberately independent of Request.Body. Even a different field
	// order would change LedgerCore's hash of an in-flight request.
	postBody = `{"description":"StepRail payment","entries":[` +
		`{"account_id":"` + buyer + `","currency":"USD","amount":-2500},` +
		`{"account_id":"` + shop + `","currency":"USD","amount":2500}]}`
)

func encoded(value any) json.RawMessage {
	b, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	return b
}

func purchase(soldOut bool) history.Event {
	order := Order{Transfer: ledger.Transfer{From: buyer, To: shop, Cents: 2500}, SoldOut: soldOut}
	return history.Event{Kind: history.WorkflowStarted, Name: "purchase", Version: 1, Payload: encoded(order)}
}

func schedule(name string, generation uint64) history.Event {
	cmd := submission{Request: ledger.Request{
		Transfer: ledger.Transfer{From: buyer, To: shop, Cents: 2500}, Generation: generation,
	}}
	if name == "ledger.reverse" {
		cmd.Original = txID
	} else {
		cmd.Body = []byte(postBody)
	}
	return history.Event{Kind: history.ActivityScheduled, Name: name, Payload: encoded(cmd),
		Options: history.ActivityOptions{Timeout: 12 * time.Second}}
}

func delivery(soldOut bool) history.Event {
	return history.Event{Kind: history.ActivityScheduled, Name: "order.fulfill",
		Payload: encoded(fulfillment{TransactionID: txID, SoldOut: soldOut})}
}

func outcome(result any) history.Event {
	return history.Event{Kind: history.ActivityCompleted, Payload: encoded(result)}
}

// Build each prefix independently of Saga. A restart after a schedule or
// timer must produce no command until the corresponding outcome arrives.
func replayPrefixes(t *testing.T, stream ...history.Event) {
	t.Helper()
	var r workflow.Registry
	if err := workflow.Register(&r, "purchase", 1, Saga); err != nil {
		t.Fatal(err)
	}
	h := history.History{ID: "order-1"}
	for i, event := range stream {
		var want *history.Event
		switch event.Kind {
		case history.ActivityScheduled:
			h.Status = history.Waiting
		case history.TimerStarted:
			h.Status = history.Sleeping
		case history.WorkflowCompleted:
			h.Status = history.Completed
		case history.WorkflowFailed:
			h.Status = history.Failed
		case history.WorkflowStarted, history.ActivityCompleted, history.ActivityFailed, history.ActivityTimedOut, history.TimerFired:
			if event.Kind != history.WorkflowStarted {
				event.ScheduledSeq = int64(i)
			}
			h.Status = history.Running
			if i+1 == len(stream) {
				t.Fatalf("missing expected command after %s", event.Kind)
			}
			want = &stream[i+1]
		default:
			t.Fatalf("unexpected fixture event %s", event.Kind)
		}
		h.Events = append(h.Events, history.Record{Seq: int64(i + 1), Event: event})
		got, err := r.Replay(h)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("replay after event %d (%s) returned %+v, %v, want %+v", i+1, event.Kind, got, err, want)
		}
	}
}

func TestSagaPaid(t *testing.T) {
	replayPrefixes(t, purchase(false), schedule("ledger.post", 0),
		outcome(ledger.Result{State: ledger.Committed, ID: txID}),
		delivery(false), outcome("accepted"),
		history.Event{Kind: history.WorkflowCompleted, Payload: encoded(Receipt{Status: "paid", TransactionID: txID})})
}

func TestSagaRetriesAndCompensation(t *testing.T) {
	// A timeout, a lost response and even an unverified failure must all
	// retain identical command bytes. Only a confirmed failed generation
	// permits changing keys. Exercise the same rule for posting and reversal.
	attempts := []struct {
		generation uint64
		result     history.Event
		wait       time.Duration
	}{
		{0, history.Event{Kind: history.ActivityTimedOut, Payload: encoded(nil)}, 250 * time.Millisecond},
		{0, history.Event{Kind: history.ActivityFailed, Payload: encoded("response lost")}, 500 * time.Millisecond},
		{0, outcome(ledger.Result{State: ledger.Unknown, Code: "in_progress"}), time.Second},
		{0, outcome(ledger.Result{State: ledger.Committed}), 2 * time.Second}, // Missing receipt ID.
		{0, outcome(ledger.Result{State: ledger.Failed, Code: "unexpected"}), 4 * time.Second},
		{0, outcome(ledger.Result{State: ledger.Unknown, Code: "prior_attempt_failed"}), 5 * time.Second},
		{0, outcome(ledger.Result{State: ledger.Failed, Code: "prior_attempt_failed"}), 5 * time.Second},
		{1, history.Event{Kind: history.ActivityTimedOut, Payload: encoded(nil)}, 5 * time.Second},
	}
	stream := []history.Event{purchase(true)}
	for _, op := range []struct{ name, id string }{{"ledger.post", txID}, {"ledger.reverse", revID}} {
		for _, a := range attempts {
			stream = append(stream, schedule(op.name, a.generation), a.result,
				history.Event{Kind: history.TimerStarted, Delay: a.wait, Payload: encoded(nil)},
				history.Event{Kind: history.TimerFired, Payload: encoded(nil)})
		}
		stream = append(stream, schedule(op.name, 1), outcome(ledger.Result{State: ledger.Committed, ID: op.id}))
		if op.name == "ledger.post" {
			stream = append(stream, delivery(true), outcome("sold_out"))
		}
	}
	receipt := Receipt{Status: "compensated", TransactionID: txID, ReversalID: revID}
	replayPrefixes(t, append(stream, history.Event{Kind: history.WorkflowCompleted, Payload: encoded(receipt)})...)
}

func TestSagaFailureBoundaries(t *testing.T) {
	posted := outcome(ledger.Result{State: ledger.Committed, ID: txID})
	declined := outcome(ledger.Result{State: ledger.Rejected, Code: "overdraft"})
	conflict := outcome(ledger.Result{State: ledger.Conflict, Code: "idempotency_conflict"})
	failed := func(msg string) history.Event {
		return history.Event{Kind: history.WorkflowFailed, Payload: encoded(msg)}
	}

	invalid := purchase(false)
	invalid.Payload = encoded(Order{Transfer: ledger.Transfer{From: buyer, To: buyer, Cents: 2500}})
	replayPrefixes(t, invalid, failed("expected two distinct lowercase account UUIDs"))
	replayPrefixes(t, purchase(false), schedule("ledger.post", 0), declined, failed("ledger.post rejected: overdraft"))
	replayPrefixes(t, purchase(false), schedule("ledger.post", 0), conflict,
		failed("ledger.post requires reconciliation: idempotency_conflict"))
	replayPrefixes(t, purchase(true), schedule("ledger.post", 0), posted, delivery(true), outcome("sold_out"),
		schedule("ledger.reverse", 0), declined,
		failed("compensation required for transaction "+txID+": ledger.reverse rejected: overdraft"))

	// SoldOut selects a fixture, but only a recorded refusal can authorize a reversal.
	for _, unresolved := range []history.Event{outcome("unknown"), {Kind: history.ActivityFailed, Payload: encoded("offline")}} {
		replayPrefixes(t, purchase(true), schedule("ledger.post", 0), posted, delivery(true), unresolved,
			failed("fulfillment unresolved for transaction "+txID))
	}
}

func TestSagaRejectsChangedPostingBytes(t *testing.T) {
	var r workflow.Registry
	if err := workflow.Register(&r, "purchase", 1, Saga); err != nil {
		t.Fatal(err)
	}
	changed := schedule("ledger.post", 0)
	var cmd submission
	if err := json.Unmarshal(changed.Payload, &cmd); err != nil {
		t.Fatal(err)
	}
	cmd.Body = append(cmd.Body, ' ') // Same JSON value, different bytes on the wire.
	changed.Payload = encoded(cmd)
	h := history.History{ID: "order-1", Status: history.Waiting, Events: []history.Record{
		{Seq: 1, Event: purchase(false)}, {Seq: 2, Event: changed},
	}}
	if next, err := r.Replay(h); !errors.Is(err, workflow.ErrNondeterminism) || next != nil {
		t.Fatalf("changed posting bytes produced %+v, %v", next, err)
	}
}
