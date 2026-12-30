package main

import (
	"encoding/json"
	"fmt"
	"reflect"
	"time"

	"execengine/examples/payment"
	"execengine/internal/history"
	"execengine/internal/ledger"
	"execengine/internal/ledgercheck"
	"execengine/internal/workflow"
)

// Replay trusts activity outcomes. Check them against the expected purchase
// as well, since an incorrect fulfillment decision can replay perfectly.
func checkHistory(h history.History, input []byte, prefix int) error {
	if len(h.Events) != prefix {
		return fmt.Errorf("got %d events, expected %d", len(h.Events), prefix)
	}
	if err := h.Validate(); err != nil {
		return err
	}
	var order payment.Order
	if err := json.Unmarshal(input, &order); err != nil {
		return err
	}
	if err := order.Validate(); err != nil {
		return err
	}
	post, err := transactionAt(h, 3)
	if err != nil {
		return err
	}
	reversal, err := transactionAt(h, 7)
	if err != nil {
		return err
	}
	if reversal != "" && reversal == post {
		return fmt.Errorf("reversal reused posting ID %s", post)
	}
	want := purchaseTrace(input, order, post, reversal)
	if prefix > len(want) {
		return fmt.Errorf("unexpected events after purchase completion at %d", len(want))
	}

	var registry workflow.Registry
	if err := workflow.Register(&registry, "purchase", 1, payment.Saga); err != nil {
		return err
	}
	snapshot := history.History{ID: h.ID}
	for i, record := range h.Events {
		if !reflect.DeepEqual(record.Event, want[i]) {
			return fmt.Errorf("event %d: got %s, want %s", i+1, traceJSON(record.Event), traceJSON(want[i]))
		}
		// Every persisted prefix must resume at exactly the next command.
		// Waiting and terminal histories must emit nothing.
		snapshot.Events = h.Events[:i+1]
		var next *history.Event
		switch record.Kind {
		case history.ActivityScheduled:
			snapshot.Status = history.Waiting
		case history.WorkflowCompleted:
			snapshot.Status = history.Completed
		default:
			snapshot.Status = history.Running
			next = &want[i+1]
		}
		got, err := registry.Replay(snapshot)
		if err != nil {
			return fmt.Errorf("replay through event %d: %w", i+1, err)
		}
		if !reflect.DeepEqual(got, next) {
			return fmt.Errorf("replay through event %d proposed %s, want %s", i+1, traceJSON(got), traceJSON(next))
		}
	}
	return nil
}

// IDs are the only values assigned outside the test. Their actual ledger
// entries are checked separately. An unreached outcome has no ID yet.
func transactionAt(h history.History, seq int) (string, error) {
	if len(h.Events) < seq {
		return "", nil
	}
	var result ledger.Result
	if json.Unmarshal(h.Events[seq-1].Payload, &result) != nil || !ledgercheck.ValidID(result.ID) {
		return "", fmt.Errorf("invalid transaction ID at event %d", seq)
	}
	return result.ID, nil
}

func traceJSON(v any) json.RawMessage {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err) // Only fixed types and validated event payloads.
	}
	return data
}

func purchaseTrace(input []byte, order payment.Order, post, reversal string) []history.Event {
	schedule := func(name, original string) history.Event {
		req := ledger.Request{Transfer: order.Transfer, Original: original}
		command := struct {
			ledger.Request
			Body []byte `json:"body,omitempty"`
		}{req, req.Body()}
		return history.Event{Kind: history.ActivityScheduled, Name: name, Payload: traceJSON(command),
			Options: history.ActivityOptions{Timeout: 12 * time.Second}}
	}
	committed := func(seq int64, id string) history.Event {
		return history.Event{Kind: history.ActivityCompleted, ScheduledSeq: seq,
			Payload: traceJSON(ledger.Result{State: ledger.Committed, ID: id})}
	}
	fulfill := struct {
		TransactionID string `json:"transaction_id"`
		SoldOut       bool   `json:"sold_out"`
	}{post, order.SoldOut}
	events := []history.Event{
		{Kind: history.WorkflowStarted, Name: "purchase", Version: 1, Payload: input},
		schedule("ledger.post", ""),
		committed(2, post),
		{Kind: history.ActivityScheduled, Name: "order.fulfill", Payload: traceJSON(fulfill)},
	}
	receipt := payment.Receipt{Status: "paid", TransactionID: post}
	if order.SoldOut {
		events = append(events, history.Event{Kind: history.ActivityCompleted, ScheduledSeq: 4, Payload: traceJSON("sold_out")},
			schedule("ledger.reverse", post), committed(6, reversal))
		receipt.Status, receipt.ReversalID = "compensated", reversal
	} else {
		events = append(events, history.Event{Kind: history.ActivityCompleted, ScheduledSeq: 4, Payload: traceJSON("accepted")})
	}
	return append(events, history.Event{Kind: history.WorkflowCompleted, Payload: traceJSON(receipt)})
}
