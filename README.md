# StepRail

StepRail runs ordinary Go workflows across independent workers. PostgreSQL stores every decision, result and timer. After a crash, the coordinator replays the function from the beginning, rebuilding local variables from recorded results.

```go
func Workflow(ctx *workflow.Context, cents int64) (string, error) {
    authorization, err := workflow.Activity[string](ctx, "authorize", cents)
    if err != nil {
        return "", err
    }
    return workflow.Activity[string](ctx, "capture", authorization)
}
```

## Crash tests

Each command starts an isolated cluster with Docker Compose on macOS arm64 or Linux and cleans up afterward.

| Run from the repository root | What the test verifies |
| --- | --- |
| [`./scripts/test-cluster.sh`](scripts/test-cluster.sh) | Kill a worker during authorization and the coordinator during capture. One submission produces [six events and one receipt](results/cluster-recovery.txt). |
| [`./scripts/test-timers.sh`](scripts/test-timers.sh) | Kill every process, including Postgres. Recover two original deadlines, force two timeouts and kill the coordinator again during exponential backoff. |

In [one local run](results/timer-recovery.txt), the 16-second timer fired **44.369 ms** after its original deadline. The timer that expired during downtime fired **98.397 ms** after the coordinator restart request.

Workers poll over [gRPC](proto/engine.proto). A heartbeat extends a lease but cannot extend an activity timeout. **Activities can run more than once.** Postgres accepts one outcome per schedule. Retries keep the original activity identity for external idempotency. These payments are simulated. [DESIGN.md](DESIGN.md) covers the failure cases and tradeoffs.

## Run a delayed payment

```sh
docker compose up --build -d --wait --scale worker=2
docker compose exec -T coordinator /steprail -id payment-1 -cents 2500 -after 5s run
docker compose down
```

The [delayed workflow](examples/payment/scheduled.go) uses durable sleep and capped retries. Omit `-after` for the [original workflow](examples/payment/workflow.go) above. Repeating the same request returns the original receipt. The local gRPC endpoint is unauthenticated.

## Tests and measurements

Run `./scripts/test-history.sh -race` with Go 1.25+ and Docker for integration, restart and replay tests. Use `go test ./...` for database-free tests.

One event insert with task scheduling took **305 µs** with autocommit and **777 µs** with explicit transaction commands on an Apple M5 Pro with local Postgres and synchronous commits. Both are medians of five run averages, 1,000 inserts per run. [Measurements](results/history-darwin-arm64.txt) · [Method](DESIGN.md#measuring-the-write-path)
