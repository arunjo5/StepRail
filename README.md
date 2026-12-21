# StepRail

StepRail is a durable execution engine in Go built around an append-only PostgreSQL history. The current implementation stores workflow starts, activity schedules and outcomes, and terminal decisions. It reconstructs workflow status from those records. Executing and replaying Go workflow functions comes next.

## Run the crash tests

Use Go 1.25 or newer and a running Docker engine with Compose on macOS arm64 or Linux.

```sh
./scripts/test-history.sh -v
```

The script starts an isolated PostgreSQL 16 instance on a free loopback port and removes the container and volume on exit. Add `-race` to enable Go's race detector. For the state machine alone, run `go test ./...` without a database.

## What the tests prove

- **Recovery under contention.** [Pause one writer](internal/history/contention_test.go) halfway through a batch. Wait for PostgreSQL to confirm another writer is blocked on it. Kill the first writer. Only the second writer's batch may survive.
- **Atomic writes.** Kill the client on either side of a commit, including after a single autocommitted insert. A retry must leave exactly one copy of each event.
- **Concurrent writers.** Race 16 callers on one workflow. Every identical start succeeds, then exactly one writer claims the next position.
- **Database recovery.** Kill PostgreSQL with a workflow waiting on an activity. A fresh process must read back the same events, timestamps and status after restart.

Each event has a per-workflow sequence number. The [store](internal/history/store.go) checks the last sequence the caller observed, and the [primary key](internal/history/schema.sql) resolves races between writers. A stale writer reloads history before deciding what remains to do.

## Storage benchmark

On an Apple M5 Pro with local PostgreSQL, a single event insert took **295 µs** with autocommit and **772 µs** with explicit transaction commands. Both used synchronous commits. These are medians of five run averages with 1,000 inserts per run. [Raw numbers](results/history-darwin-arm64.txt) · [Method and reproduction](DESIGN.md#measuring-the-write-path)

The payment events are test data. This measures storage only. See [DESIGN.md](DESIGN.md) for the failure model, transition rules and replay contract.
