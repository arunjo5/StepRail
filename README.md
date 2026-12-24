# StepRail

StepRail runs ordinary Go workflows across a coordinator and independent workers. PostgreSQL stores the event history. After a crash, the coordinator replays the function, restores local variables from recorded results and schedules the next activity.

```go
func Workflow(ctx *workflow.Context, cents int64) (string, error) {
    authorization, err := workflow.Activity[string](ctx, "authorize", cents)
    if err != nil {
        return "", err
    }
    return workflow.Activity[string](ctx, "capture", authorization)
}
```

## Kill a worker and the coordinator

With Docker Compose on macOS arm64 or Linux, run the [crash test](scripts/test-cluster.sh) from the repository root.

```sh
./scripts/test-cluster.sh
```

The test submits one [simulated payment](examples/payment/workflow.go). It kills the worker during authorization, waits for a second worker to take over, then kills the coordinator during capture. After restart it verifies all six events and checks that the receipt matches the recorded authorization. The test removes its isolated cluster on exit. [See a recorded run](results/cluster-recovery.txt).

Workers poll over [gRPC](proto/engine.proto) and renew a lease while they run. Postgres rejects late results from expired attempts. **An activity can run more than once.** Only one outcome can enter history per schedule. The demo moves no money. [DESIGN.md](DESIGN.md) explains how replay, leases and external idempotency fit together.

## Run your own cluster

```sh
docker compose up --build -d --wait --scale worker=2
docker compose exec -T coordinator /steprail -id payment-1 -cents 2500 run
docker compose down
```

Repeating the command with the same ID and amount returns the original receipt. Use a new ID for a new payment. Compose keeps the database volume across restarts. The local gRPC endpoint is unauthenticated.

## Tests and measurements

Run `./scripts/test-history.sh -race` with Go 1.25+ and Docker for the integration suite, PostgreSQL restart and replay compatibility checks. Use `go test ./...` for database-free tests.

A single event insert with task scheduling took **310 µs** with autocommit and **833 µs** with explicit transaction commands on an Apple M5 Pro with local PostgreSQL. Both used synchronous commits. Figures are medians of five run averages, 1,000 inserts per run. [Raw measurements](results/history-darwin-arm64.txt) · [Method](DESIGN.md#measuring-the-write-path)
