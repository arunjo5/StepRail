// Command steprail submits and inspects the example payment workflow.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"execengine/examples/payment"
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
	timeout := flag.Duration("timeout", 30*time.Second, "total RPC deadline")
	flag.Parse()
	log.SetFlags(0)
	if flag.NArg() != 1 || (*id == "" && flag.Arg(0) != "health") {
		log.Fatal("usage: steprail -id ID [-cents N] [-after D] run|start|status|wait")
	}
	if *after < 0 || *after%time.Millisecond != 0 {
		log.Fatal("delay must be a nonnegative whole number of milliseconds")
	}
	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	if err := run(ctx, conn, flag.Arg(0), *id, *cents, *after); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, conn *grpc.ClientConn, command, id string, cents int64, after time.Duration) error {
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
		req := &rpc.StartRequest{
			WorkflowId: id, Name: "payment", Version: 1, Input: []byte(strconv.FormatInt(cents, 10)),
		}
		if after > 0 {
			input, err := json.Marshal(payment.ScheduledInput{Cents: cents, After: after})
			if err != nil {
				return err
			}
			req.Version, req.Input = 2, input
		}
		_, err := client.Start(ctx, req, grpc.WaitForReady(true))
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
