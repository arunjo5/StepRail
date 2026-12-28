package payment

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"execengine/internal/ledger"
	"execengine/internal/worker"
)

// Handlers keeps all external I/O outside replay. A worker may submit only
// the generation recorded in its task, even after losing its lease.
func Handlers(client *ledger.Client) map[string]worker.Handler {
	submit := func(ctx context.Context, task worker.Task) (json.RawMessage, error) {
		var cmd submission
		if json.Unmarshal(task.Input, &cmd) != nil || (task.Name == reverse) != (cmd.Original != "") ||
			!bytes.Equal(cmd.Body, cmd.Request.Body()) {
			return json.Marshal(ledger.Result{State: ledger.Conflict, Code: "incompatible_command"})
		}
		return json.Marshal(client.Submit(ctx, task.WorkflowID, cmd.Request))
	}
	return map[string]worker.Handler{post: submit, reverse: submit, fulfill: fulfillOrder}
}

// The fixture makes a stable decision for this order across redeliveries.
// A real fulfillment service would need its own idempotent operation.
func fulfillOrder(_ context.Context, task worker.Task) (json.RawMessage, error) {
	var order fulfillment
	if json.Unmarshal(task.Input, &order) != nil || order.TransactionID == "" {
		return nil, errors.New("missing posting for fulfillment")
	}
	if order.SoldOut {
		return json.Marshal("sold_out")
	}
	return json.Marshal("accepted")
}
