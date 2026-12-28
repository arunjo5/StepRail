// Command steprail submits and inspects payments and purchases.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"execengine/examples/payment"
	"execengine/internal/ledger"
	"execengine/internal/rpc"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:7233", "coordinator address")
	id := flag.String("id", "", "unique payment workflow ID")
	cents := flag.Int64("cents", 2500, "payment amount in cents")
	after := flag.Duration("after", 0, "schedule a delayed payment with retries (e.g. 10s)")
	from := flag.String("from", "", "LedgerCore debit account UUID")
	to := flag.String("to", "", "LedgerCore credit account UUID")
	soldOut := flag.Bool("sold-out", false, "simulate a fulfillment refusal after payment")
	timeout := flag.Duration("timeout", 30*time.Second, "total RPC deadline")
	flag.Parse()
	log.SetFlags(0)
	if flag.NArg() != 1 || (*id == "" && flag.Arg(0) != "health") {
		log.Fatal("usage: steprail -id ID [-cents N] [-after D | -from UUID -to UUID [-sold-out]] run|start|status|wait")
	}
	if *after < 0 || *after%time.Millisecond != 0 {
		log.Fatal("delay must be a nonnegative whole number of milliseconds")
	}
	order := payment.Order{Transfer: ledger.Transfer{From: *from, To: *to, Cents: *cents}, SoldOut: *soldOut}
	// Explicit but empty flags (e.g. an unset shell variable) must never
	// silently select a simulated payment.
	purchase := *soldOut
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "from" || f.Name == "to" {
			purchase = true
		}
	})
	if purchase {
		if *after != 0 {
			log.Fatal("-after is only available for simulated payments")
		}
		if err := order.Validate(); err != nil {
			log.Fatal(err)
		}
	}
	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	if err := run(ctx, conn, flag.Arg(0), *id, order, *after); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, conn *grpc.ClientConn, command, id string, order payment.Order, after time.Duration) error {
	client := rpc.NewEngineClient(conn)
	switch command {
	case "health":
		reply, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
		if err != nil {
			return err
		}
		if reply.Status != healthpb.HealthCheckResponse_SERVING {
			return fmt.Errorf("coordinator status %s", reply.Status)
		}
		return nil
	case "start", "run":
		req := &rpc.StartRequest{WorkflowId: id, Name: "payment", Version: 1}
		var input any = order.Cents
		switch {
		case order.From != "":
			req.Name, input = "purchase", order
		case after > 0:
			req.Version, input = 2, payment.ScheduledInput{Cents: order.Cents, After: after}
		}
		var err error
		req.Input, err = json.Marshal(input)
		if err != nil {
			return err
		}
		_, err = client.Start(ctx, req, grpc.WaitForReady(true))
		if err != nil {
			return err
		}
		if command == "start" {
			fmt.Printf("accepted %q\n", id)
			return nil
		}
	case "status", "wait":
	default:
		return fmt.Errorf("unknown command %q", command)
	}

	for {
		state, err := client.Describe(ctx, &rpc.WorkflowID{WorkflowId: id}, grpc.WaitForReady(true))
		if err != nil {
			return err
		}
		if command == "status" || state.Status == "completed" || state.Status == "failed" {
			var deadline string
			if state.DeadlineUnixMicros != 0 {
				deadline = time.UnixMicro(state.DeadlineUnixMicros).UTC().Format(time.RFC3339Nano)
			}
			return json.NewEncoder(os.Stdout).Encode(struct {
				ID       string          `json:"id"`
				Status   string          `json:"status"`
				Seq      int64           `json:"seq"`
				Activity string          `json:"activity,omitempty"`
				Deadline string          `json:"deadline,omitempty"`
				Result   json.RawMessage `json:"result,omitempty"`
			}{id, state.Status, state.Seq, state.Activity, deadline, state.Result})
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}
