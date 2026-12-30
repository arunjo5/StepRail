// Command coordinator replays workflows and serves the gRPC activity protocol.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"execengine/examples/payment"
	"execengine/internal/coordinator"
	"execengine/internal/history"
	"execengine/internal/rpc"
	"execengine/internal/workflow"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func main() {
	addr := flag.String("listen", "127.0.0.1:7233", "gRPC listen address")
	lease := flag.Duration("lease", 3*time.Second, "duration of a task claim")
	decisions := flag.Int("decisions", 1, "concurrent workflow decisions (1-64)")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *addr, *lease, *decisions); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, addr string, ttl time.Duration, decisions int) error {
	if err := coordinator.ValidateDecisionConcurrency(decisions); err != nil {
		return err
	}
	if ttl < 100*time.Millisecond || ttl%time.Millisecond != 0 {
		return fmt.Errorf("lease must be at least 100ms and a whole number of milliseconds")
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return fmt.Errorf("DATABASE_URL required")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()
	store := history.New(pool)
	if err := store.Migrate(ctx); err != nil {
		return err
	}
	var registry workflow.Registry
	if err := workflow.Register(&registry, "payment", 1, payment.Workflow); err != nil {
		return err
	}
	if err := workflow.Register(&registry, "payment", 2, payment.Scheduled); err != nil {
		return err
	}
	if err := workflow.Register(&registry, "purchase", 1, payment.Saga); err != nil {
		return err
	}
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer lis.Close()
	engine := coordinator.New(store, &registry, ttl)
	server := grpc.NewServer()
	rpc.RegisterEngineServer(server, engine)
	healthpb.RegisterHealthServer(server, health.NewServer())

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 2)
	go func() { done <- engine.RunWithConcurrency(runCtx, decisions) }()
	go func() { done <- server.Serve(lis) }()
	log.Printf("coordinator listening on %s, lease %v, decisions %d", lis.Addr(), ttl, decisions)
	err = <-done
	cancel()
	server.Stop()
	<-done
	return err
}
