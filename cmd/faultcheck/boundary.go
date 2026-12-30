package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"execengine/internal/worker"

	"github.com/jackc/pgx/v5"
)

// Seq is the history position being written, or the ActivityScheduled
// position for worker cuts. Races let the operation run until SIGKILL or
// its return, whichever happens first. The next step cannot overtake it.
type cut struct {
	ID    string
	Seq   int
	Phase string
}

const (
	before      = "before"
	after       = "after"
	commitRace  = "commit-race"
	claimed     = "claimed"
	returned    = "returned"
	handlerRace = "handler-race"
)

func (c cut) worker() bool {
	return c.Phase == claimed || c.Phase == returned || c.Phase == handlerRace
}

type marker struct {
	cut
	Backend uint32
	Result  json.RawMessage

	// Local supervisor measurements, never read from the child.
	killedAt  time.Time
	remaining time.Duration
}

// A marker is evidence that the victim reached the injection point, never
// evidence of a kill. Only the supervisor can observe the exit signal.
func (m marker) signal() {
	if err := json.NewEncoder(os.Stdout).Encode(m); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func (c cut) wrap(fn worker.Handler) worker.Handler {
	return func(ctx context.Context, t worker.Task) (json.RawMessage, error) {
		if t.WorkflowID != c.ID || t.ScheduledSeq != int64(c.Seq) {
			return fn(ctx, t)
		}
		if c.Phase == claimed || c.Phase == handlerRace {
			marker{cut: c}.signal()
			if c.Phase == claimed {
				select {}
			}
		}
		result, err := fn(ctx, t)
		if c.Phase == returned && err == nil {
			marker{cut: c, Result: result}.signal()
		}
		select {} // No Complete RPC can escape before the kill.
	}
}

// Only the victim coordinator has this QueryTracer. Its pool has one
// connection, so no other task can be claimed while a trace hook is parked.
type barrier struct {
	cut
	insert  bool
	pending *pgx.Conn
	payload json.RawMessage
}

func (b *barrier) announce(conn *pgx.Conn) {
	marker{cut: b.cut, Backend: conn.PgConn().PID(), Result: b.payload}.signal()
	if b.Phase != commitRace {
		select {}
	}
}

func (b *barrier) TraceQueryStart(ctx context.Context, conn *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	b.insert = strings.HasPrefix(strings.TrimSpace(q.SQL), "INSERT INTO workflow_events ") &&
		len(q.Args) >= 7 && q.Args[0] == b.ID && q.Args[1] == int64(b.Seq)
	if b.insert {
		b.payload, _ = q.Args[6].(json.RawMessage)
		// Start is a single autocommit statement. There is no separate
		// COMMIT to intercept, so its first cut is before the INSERT.
		if b.Seq == 1 && b.Phase != after {
			b.announce(conn)
		}
	}
	if b.pending == conn && strings.EqualFold(q.SQL, "commit") && b.Phase != after {
		b.announce(conn)
	}
	return ctx
}

func (b *barrier) TraceQueryEnd(_ context.Context, conn *pgx.Conn, q pgx.TraceQueryEndData) {
	if q.Err != nil || q.CommandTag.String() == "ROLLBACK" {
		b.pending = nil
		return
	}
	if b.insert && q.CommandTag.Insert() && q.CommandTag.RowsAffected() == 1 {
		if b.Seq > 1 {
			b.pending = conn
			return
		}
	} else if b.pending != conn || q.CommandTag.String() != "COMMIT" {
		return
	}
	if b.Phase == after {
		b.announce(conn)
	}
	select {} // Bound a COMMIT race even if PostgreSQL wins it.
}
