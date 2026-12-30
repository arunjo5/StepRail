package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"execengine/examples/payment"
	"execengine/internal/history"
	"execengine/internal/ledger"
	"execengine/internal/ledgercheck"
	"execengine/internal/rpc"
)

type purchase struct {
	order   payment.Order
	request *rpc.StartRequest
	receipt []byte
}

const clients = 32

func throughput(ctx context.Context, ledger *ledgercheck.Client, smoke bool) error {
	warmup, n, rounds := 200, 3000, 5
	if smoke {
		warmup, n, rounds = 8, 64, 1
	}
	conn, err := dial("coordinator:7233")
	if err != nil {
		return err
	}
	defer conn.Close()
	client := rpc.NewEngineClient(conn)
	db, err := openPool(ctx, "public", nil)
	if err != nil {
		return err
	}
	defer db.Close()
	store := history.New(db)
	fmt.Printf("path=paid amount_cents=1250 clients=%d warmup=%d rounds=%d per_round=%d\n", clients, warmup, rounds, n)
	var elapsed []time.Duration
	for round := 0; round <= rounds; round++ {
		count := n
		if round == 0 {
			count = warmup
		}
		orders, err := prepare(ctx, ledger, round, count)
		if err != nil {
			return fmt.Errorf("round %d setup: %w", round, err)
		}
		duration, err := execute(ctx, client, orders)
		if err != nil {
			return fmt.Errorf("round %d load: %w", round, err)
		}
		if err := verify(ctx, store, ledger, orders); err != nil {
			return fmt.Errorf("round %d verify: %w", round, err)
		}
		var tasks, events int
		err = db.QueryRow(ctx, "SELECT (SELECT count(*) FROM workflow_tasks),count(*) FROM workflow_events").Scan(&tasks, &events)
		if err != nil {
			return err
		}
		if tasks != 0 || events != 6*(warmup+round*n) {
			return fmt.Errorf("round %d unexpected tasks=%d events=%d", round, tasks, events)
		}
		if round != 0 && !smoke {
			fmt.Printf("round=%d verified=%d elapsed_ns=%d purchases_per_s=%.2f\n", round, n, duration.Nanoseconds(), float64(n)/duration.Seconds())
			elapsed = append(elapsed, duration)
		}
	}
	checks, err := ledger.Audit(ctx, warmup+rounds*n, 0)
	if err != nil {
		return err
	}
	fmt.Printf("PASS verified_including_warmup=%d pending=0 failed=0 tasks=0 reconciliation_checks=%d\n", warmup+rounds*n, checks)
	if !smoke {
		r := rates(elapsed, n)
		fmt.Printf("purchases_per_s median=%.2f min=%.2f max=%.2f\n", percentile(r, 50), r[0], r[len(r)-1])
	}
	return nil
}

// Fresh accounts make a duplicate visible in the per-account entries even
// when unrelated purchases are processed concurrently.
func prepare(ctx context.Context, c *ledgercheck.Client, round, n int) ([]purchase, error) {
	orders := make([]purchase, n)
	err := bounded(ctx, n, 8, func(ctx context.Context, _, i int) error {
		from, to, err := c.Setup(ctx)
		if err != nil {
			return err
		}
		order := payment.Order{Transfer: ledger.Transfer{From: from, To: to, Cents: 1250}}
		input, err := json.Marshal(order)
		if err != nil {
			return err
		}
		orders[i] = purchase{order: order, request: &rpc.StartRequest{
			WorkflowId: fmt.Sprintf("bench-%d-%d", round, i), Name: "purchase", Version: 1, Input: input,
		}}
		return nil
	})
	return orders, err
}

// The clock includes filling and draining the client window. A successful
// Start alone doesn't finish a sample. Wait for the terminal gRPC result.
func execute(ctx context.Context, client rpc.EngineClient, orders []purchase) (time.Duration, error) {
	start := time.Now()
	err := bounded(ctx, len(orders), clients, func(ctx context.Context, _, i int) error {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		p := &orders[i]
		if _, err := client.Start(ctx, p.request); err != nil {
			return err
		}
		result, err := await(ctx, client, p.request.WorkflowId, 6)
		p.receipt = result
		return err
	})
	return time.Since(start), err
}

func verify(ctx context.Context, store *history.Store, c *ledgercheck.Client, orders []purchase) error {
	return bounded(ctx, len(orders), 8, func(ctx context.Context, _, i int) error {
		p := orders[i]
		h, err := store.Load(ctx, p.request.WorkflowId)
		if err != nil {
			return err
		}
		if err := checkHistory(h, p.request.Input, 6); err != nil {
			return err
		}
		if !bytes.Equal(h.Events[5].Payload, p.receipt) {
			return errors.New("Describe receipt differs from terminal event")
		}
		return c.Verify(ctx, p.receipt, p.order.From, p.order.To, p.order.Cents, false)
	})
}
