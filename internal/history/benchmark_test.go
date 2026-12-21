package history

import (
	"encoding/json"
	"strconv"
	"testing"

	"github.com/jackc/pgx/v5"
)

// BenchmarkInsert compares the same single-row write with and without explicit
// BEGIN and COMMIT. Both paths use the same database durability settings.
func BenchmarkInsert(b *testing.B) {
	for _, mode := range []string{"explicit", "autocommit"} {
		b.Run(mode, func(b *testing.B) {
			store := integrationStore(b)
			ctx := b.Context()
			start := Event{Kind: WorkflowStarted, Name: "payment", Version: 1, Payload: json.RawMessage(`{"cents":2500}`)}
			for i := 0; b.Loop(); i++ {
				id := strconv.Itoa(i)
				var err error
				if mode == "explicit" {
					err = pgx.BeginFunc(ctx, store.pool, func(tx pgx.Tx) error {
						return insert(ctx, tx, id, 1, start)
					})
				} else {
					err = insert(ctx, store.pool, id, 1, start)
				}
				if err != nil {
					b.Fatal(err)
				}
			}
			var rows int
			if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM workflow_events").Scan(&rows); err != nil {
				b.Fatal(err)
			}
			if rows != b.N {
				b.Fatalf("stored %d events, want %d", rows, b.N)
			}
		})
	}
}

// One short history per iteration. No workflow code or external service runs.
func BenchmarkPaymentHistory(b *testing.B) {
	s := integrationStore(b)
	ctx := b.Context()
	input := json.RawMessage(`{"cents":2500}`)
	post := Event{Kind: ActivityScheduled, Name: "post", Payload: input}
	result := Event{Kind: ActivityCompleted, ScheduledSeq: 2, Payload: json.RawMessage(`"posted"`)}
	done := Event{Kind: WorkflowCompleted, Payload: json.RawMessage(`"paid"`)}
	for i := 0; b.Loop(); i++ {
		id := strconv.Itoa(i)
		if err := s.Start(ctx, id, "payment", 1, input); err != nil {
			b.Fatal(err)
		}
		if err := s.Append(ctx, id, 1, post); err != nil {
			b.Fatal(err)
		}
		if err := s.Append(ctx, id, 2, result, done); err != nil {
			b.Fatal(err)
		}
	}
	var rows int
	if err := s.pool.QueryRow(ctx, "SELECT count(*) FROM workflow_events").Scan(&rows); err != nil {
		b.Fatal(err)
	}
	if rows != 4*b.N {
		b.Fatalf("stored %d events, want %d", rows, 4*b.N)
	}
}
