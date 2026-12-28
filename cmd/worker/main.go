// Command worker executes payment activities received over gRPC.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"execengine/examples/payment"
	"execengine/internal/ledger"
	"execengine/internal/rpc"
	"execengine/internal/worker"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:7233", "coordinator address")
	id := flag.String("id", "worker-"+rand.Text()[:10], "worker identity")
	delay := flag.Duration("delay", 0, "simulated activity latency")
	ledgerURL := flag.String("ledger", os.Getenv("LEDGER_URL"), "LedgerCore API base URL including /api/v1")
	flag.Parse()
	if *delay < 0 {
		log.Fatal("delay cannot be negative")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	handlers := map[string]worker.Handler{
		"authorize": simulate(*delay, authorize),
		"capture":   simulate(*delay, capture),
	}
	if *ledgerURL != "" {
		client, err := ledger.New(*ledgerURL)
		if err != nil {
			log.Fatal(err)
		}
		for name, fn := range payment.Handlers(client) {
			handlers[name] = fn
		}
	}
	if err := worker.Run(ctx, rpc.NewEngineClient(conn), *id, handlers); err != nil {
		log.Fatal(err)
	}
}

func simulate(delay time.Duration, fn func(json.RawMessage) (json.RawMessage, error)) worker.Handler {
	return func(ctx context.Context, task worker.Task) (json.RawMessage, error) {
		if delay > 0 {
			slog.Info("activity running", "workflow", task.WorkflowID, "seq", task.ScheduledSeq)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(delay):
			}
		}
		return fn(task.Input)
	}
}

func authorize(input json.RawMessage) (json.RawMessage, error) {
	var cents int64
	if json.Unmarshal(input, &cents) != nil || cents <= 0 {
		return nil, errors.New("expected a positive amount in cents")
	}
	return json.Marshal("auth_" + rand.Text()[:12])
}

func capture(input json.RawMessage) (json.RawMessage, error) {
	var authorization string
	if json.Unmarshal(input, &authorization) != nil || authorization == "" {
		return nil, errors.New("authorization required")
	}
	return json.Marshal("receipt_" + authorization)
}
