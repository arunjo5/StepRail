# StepRail

StepRail is a durable execution engine in Go. After a crash, it runs the workflow function again from the beginning. Recorded activity results rebuild local variables, and execution stops at the first piece of work that still needs to happen.

```go
func Payment(ctx *workflow.Context, cents int64) (string, error) {
    authorization, err := workflow.Activity[string](ctx, "authorize", cents)
    if err != nil {
        return "", err
    }
    return workflow.Activity[string](ctx, "capture", authorization)
}
```

## Run the crash demo

With Go 1.25+ and Docker Compose on macOS arm64 or Linux, run this from the repository root.

```sh
./scripts/test-history.sh
```

The [demo](examples/replay) records a random authorization ID, kills the Go process and restarts PostgreSQL after a `SIGKILL`. Watch the same ID appear in the capture request from a fresh process. The final check replays a version that adds one cent and reports the first mismatch at event 2.

The activities are simulated. No money moves. The script also runs the Go tests and removes its isolated database on exit. Add `-race -v` for detailed race checks, or run `go test ./...` for database-free tests.

## How it works

- [Replay](internal/workflow/replay.go) selects the recorded workflow version and checks each activity name, input and final result against history. It never calls an activity handler.
- [PostgreSQL](internal/history/schema.sql) stores immutable events in sequence. A decision can commit only at the position it was computed for. The [contention test](internal/history/contention_test.go) kills a writer while another is blocked on that position.
- [Failure tests](internal/workflow/prefix_test.go) replay every prefix of generated histories, including branches taken after activity failures. [DESIGN.md](DESIGN.md) covers the replay algorithm, code changes and limits of the guarantee.

## Storage benchmark

On an Apple M5 Pro with local PostgreSQL, a single event insert took **295 µs** with autocommit and **772 µs** with explicit transaction commands. Both used synchronous commits. These are medians of five run averages with 1,000 inserts per run. [Raw numbers](results/history-darwin-arm64.txt) · [Method](DESIGN.md#measuring-the-write-path)
