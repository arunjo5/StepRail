package payment

import (
	"fmt"
	"time"

	"execengine/internal/ledger"
	"execengine/internal/workflow"
)

// Order is one purchase in USD. Only the fulfillment decision is simulated.
type Order struct {
	ledger.Transfer
	SoldOut bool `json:"sold_out"`
}

type Receipt struct {
	Status        string `json:"status"`
	TransactionID string `json:"transaction_id"`
	ReversalID    string `json:"reversal_id,omitempty"`
}

type fulfillment struct {
	TransactionID string `json:"transaction_id"`
	SoldOut       bool   `json:"sold_out"`
}

const (
	post    = "ledger.post"
	fulfill = "order.fulfill"
	reverse = "ledger.reverse"
)

// Saga only reverses a confirmed posting after a recorded, definitive refusal.
// A worker crash or a timeout cannot turn into a refund decision.
func Saga(ctx *workflow.Context, order Order) (Receipt, error) {
	if err := order.Validate(); err != nil {
		return Receipt{}, err
	}
	id, err := settle(ctx, ledger.Request{Transfer: order.Transfer})
	if err != nil {
		return Receipt{}, err
	}
	decision, err := workflow.Activity[string](ctx, fulfill, fulfillment{id, order.SoldOut})
	if err != nil || (decision != "accepted" && decision != "sold_out") {
		return Receipt{}, fmt.Errorf("fulfillment unresolved for transaction %s", id)
	}
	if decision == "accepted" {
		return Receipt{Status: "paid", TransactionID: id}, nil
	}
	refund, err := settle(ctx, ledger.Request{Transfer: order.Transfer, Original: id})
	if err != nil {
		return Receipt{}, fmt.Errorf("compensation required for transaction %s: %w", id, err)
	}
	return Receipt{Status: "compensated", TransactionID: id, ReversalID: refund}, nil
}

// Freeze the wire format as well as the intent. LedgerCore compares the
// original JSON bytes on a duplicate POST. A changed encoder must fail replay.
type submission struct {
	ledger.Request
	Body []byte `json:"body,omitempty"`
}

// Each pass schedules a single observation of one ledger key. A generation
// cannot advance until its predecessor's permanent failure is in history.
func settle(ctx *workflow.Context, req ledger.Request) (string, error) {
	name := post
	if req.Original != "" {
		name = reverse
	}
	wait := 250 * time.Millisecond
	for {
		command := submission{Request: req, Body: req.Body()}
		result, err := workflow.ActivityWithOptions[ledger.Result](ctx, name, command,
			workflow.ActivityOptions{Timeout: 12 * time.Second})
		if err == nil {
			switch result.State {
			case ledger.Committed:
				if result.ID != "" {
					return result.ID, nil
				}
			case ledger.Rejected:
				return "", fmt.Errorf("%s rejected: %s", name, result.Code)
			case ledger.Conflict:
				return "", fmt.Errorf("%s requires reconciliation: %s", name, result.Code)
			case ledger.Failed:
				if result.Code == "prior_attempt_failed" {
					req.Generation++
				}
			}
		}
		// In-progress, unreadable, lost or late responses leave the effect
		// unresolved. Never infer a decline from an exhausted retry budget.
		workflow.Sleep(ctx, wait)
		wait = min(wait*2, 5*time.Second)
	}
}
