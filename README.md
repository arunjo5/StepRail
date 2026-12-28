# StepRail

StepRail is a durable execution engine in Go. Write a workflow as a function. After a crash, the coordinator replays the function from its PostgreSQL event history, rebuilds local variables and schedules the next activity.

## Kill a worker after the payment commits

From the repository root with Docker Compose on macOS arm64 or Linux, run the [payment test](scripts/test-payment.sh).

```sh
./scripts/test-payment.sh
```

The test runs [LedgerCore](https://github.com/arunjo5/LedgerCore) and StepRail against separate Postgres databases. It withholds a real commit response and kills the worker. The replacement must recover the **same transaction ID**. If simulated order fulfillment rejects the purchase, the [saga](examples/payment/saga.go) posts one linked reversal.

| Failure injected | What the test checks |
| --- | --- |
| Worker dies after a posting or reversal commits | LedgerCore returns its cached receipt |
| LedgerCore dies after saving intent | The old intent fails with zero entries before a new key is used |
| Worker dies during a write | Its replacement waits for the original transaction |

[Recorded run](results/payment-recovery.txt) · **5 purchases, 6 SIGKILLs, 5 postings, 2 reversals, 0 pending transactions.** An independent [verifier](cmd/ledgercheck/main.go) checks both balances, transaction counts, entries and ledger reconciliation after each purchase. The script removes its isolated cluster on exit.

## How it works

Workers pull leased activities over [gRPC](proto/engine.proto). Postgres atomically records each event and the next task. Durable timers drive retry backoff. Expired workers cannot record results, but an activity can execute more than once. The ledger deduplicates repeated writes by key and request bytes. [Design and failure limits](DESIGN.md) · [Run a purchase manually](DESIGN.md#run-a-purchase-manually)

## More tests and measurements

- [`./scripts/test-cluster.sh`](scripts/test-cluster.sh) kills a worker and the coordinator during a simulated payment.
- [`./scripts/test-timers.sh`](scripts/test-timers.sh) restarts every process. In [one run](results/timer-recovery.txt), a 16-second timer fired 44.369 ms after its original deadline.
- `./scripts/test-history.sh -race` runs integration and replay tests with Go 1.25+ and Docker.

One event insert with task scheduling took **305 µs** with autocommit and **777 µs** with explicit transactions on an Apple M5 Pro with local Postgres. Both are medians of five run averages with synchronous commits. [Data](results/history-darwin-arm64.txt) · [Method](DESIGN.md#measuring-the-write-path)
