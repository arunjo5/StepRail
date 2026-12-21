// The runner starts a fresh copy on either side of a PostgreSQL SIGKILL.
// The second process can only read, so it cannot reconstruct missing events.
package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"time"

	"execengine/internal/history"

	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	if len(os.Args) != 2 || os.Getenv("HISTORY_TEST_DATABASE_URL") == "" {
		log.Fatal("set HISTORY_TEST_DATABASE_URL and pass write or read")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, os.Getenv("HISTORY_TEST_DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	store := history.New(pool)
	const id = "payment-42"
	switch os.Args[1] {
	case "write":
		input := json.RawMessage(`{"cents":2500,"currency":"USD"}`)
		if err := store.Migrate(ctx); err != nil {
			log.Fatal(err)
		}
		if err := store.Start(ctx, id, "payment", 1, input); err != nil {
			log.Fatal(err)
		}
		schedule := history.Event{Kind: history.ActivityScheduled, Name: "post", Payload: input}
		if err := store.Append(ctx, id, 1, schedule); err != nil {
			log.Fatal(err)
		}
	case "read":
	default:
		log.Fatal("expected write or read")
	}

	h, err := store.Load(ctx, id)
	if err != nil {
		log.Fatal(err)
	}
	if h.LastSeq() != 2 || h.Status != history.Waiting {
		log.Fatalf("unexpected history: %+v", h)
	}
	if err := json.NewEncoder(os.Stdout).Encode(h); err != nil {
		log.Fatal(err)
	}
}
