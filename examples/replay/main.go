// The test script runs this example on either side of a PostgreSQL crash.
// Activities use local fixtures. There are no calls to a payment service.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"syscall"
	"time"

	"execengine/examples/payment"
	"execengine/internal/history"
	"execengine/internal/workflow"

	"github.com/jackc/pgx/v5/pgxpool"
)

const id = "replay-payment"

func main() {
	log.SetFlags(0)
	dsn := os.Getenv("HISTORY_TEST_DATABASE_URL")
	if dsn == "" || len(os.Args) != 2 {
		log.Fatal("run ./scripts/test-history.sh to start the isolated demo")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	if os.Args[1] == "start" {
		cmd := exec.CommandContext(ctx, os.Args[0], "authorize")
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		err := cmd.Run()
		var exit *exec.ExitError
		if ctx.Err() != nil || !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			log.Fatalf("expected the workflow process to die by SIGKILL, got %v", err)
		}
		fmt.Println("Workflow process killed after recording authorization")
		return
	}

	pool, err := pgxpool.New(ctx, dsn)
	check(err)
	defer pool.Close()
	store := history.New(pool)
	var r workflow.Registry
	check(workflow.Register(&r, "payment", 1, payment.Workflow))

	switch os.Args[1] {
	case "authorize":
		check(store.Migrate(ctx))
		check(store.Start(ctx, id, "payment", 1, json.RawMessage("2500")))
		requireDecision(ctx, &r, store, history.ActivityScheduled, "authorize", "2500")
		// Only the simulated activity generates a random value. It is never
		// passed to the recovery process except through PostgreSQL.
		auth, err := json.Marshal("auth_" + rand.Text()[:12])
		check(err)
		check(store.Append(ctx, id, 2, history.Event{Kind: history.ActivityCompleted, ScheduledSeq: 2, Payload: auth}))
		fmt.Printf("Recorded authorize(2500) → %s at event 3\n", auth)
		check(syscall.Kill(os.Getpid(), syscall.SIGKILL))
	case "resume":
		resume(ctx, &r, store)
	default:
		log.Fatal("expected start or resume")
	}
}

func resume(ctx context.Context, r *workflow.Registry, store *history.Store) {
	prefix, err := store.Load(ctx, id)
	check(err)
	if prefix.LastSeq() != 3 || prefix.Events[2].Kind != history.ActivityCompleted {
		log.Fatal("missing committed authorization after restart")
	}
	auth := prefix.Events[2].Payload
	requireDecision(ctx, r, store, history.ActivityScheduled, "capture", string(auth))
	fmt.Printf("Replayed authorize from history → scheduled capture(%s) at event 4\n", auth)
	check(store.Append(ctx, id, 4, history.Event{
		Kind: history.ActivityCompleted, ScheduledSeq: 4, Payload: json.RawMessage(`"receipt-42"`),
	}))
	requireDecision(ctx, r, store, history.WorkflowCompleted, "", `"receipt-42"`)

	h, err := store.Load(ctx, id)
	check(err)
	if h.Status != history.Completed || h.LastSeq() != 6 || !bytes.Equal(h.Events[3].Payload, auth) {
		log.Fatal("unexpected final payment history")
	}
	next, err := r.Replay(h)
	check(err)
	if next != nil {
		log.Fatalf("completed workflow proposed another event: %s", next.Kind)
	}
	fmt.Println("PASS: replay matched the completed history without repeating an activity")

	// Test an incompatible deployment against the same history, read-only.
	var changed workflow.Registry
	check(workflow.Register(&changed, "payment", 1, func(c *workflow.Context, cents int64) (string, error) {
		return payment.Workflow(c, cents+1)
	}))
	next, err = changed.Replay(h)
	if next != nil || !errors.Is(err, workflow.ErrNondeterminism) {
		log.Fatalf("changed payment amount went undetected: %v", err)
	}
	fmt.Printf("PASS: rejected a one-cent code change: %v\n", err)
}

func requireDecision(ctx context.Context, r *workflow.Registry, s *history.Store, kind history.Kind, name, payload string) {
	event, err := r.Advance(ctx, s, id)
	check(err)
	if event == nil || event.Kind != kind || event.Name != name || string(event.Payload) != payload {
		log.Fatalf("expected %s %q with payload %s, got %+v", kind, name, payload, event)
	}
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
