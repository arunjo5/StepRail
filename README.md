# StepRail

StepRail is a durable execution engine in Go. Write a workflow as a function. After a crash, the coordinator replays it from its PostgreSQL event history, rebuilds local variables and schedules the next activity.

**[10,038 process kills](results/faults.txt) · 10,038 purchases · one posting each · zero duplicates.** In 1,974 cases, [LedgerCore](https://github.com/arunjo5/LedgerCore) had committed a posting or reversal before StepRail recorded its receipt. All 1,974 recovered the original transaction ID.

## Reproduce the payment test

From the repository root with Docker Compose on macOS arm64 or Linux, run the [crash test](scripts/test-faults.sh).

```sh
./scripts/test-faults.sh
```

The [payment saga](examples/payment/saga.go) uses a real double-entry ledger and simulated order fulfillment. The test kills the coordinator on both sides of every history write and the worker before and after each activity. It covers both paths, then runs 10,000 seeded trials. Use `-trials 0` for just the 38 fixed cases. Each run removes its isolated databases on exit.

| [Recorded run](results/faults.txt) | Purchases | Postings | Linked reversals |
| --- | ---: | ---: | ---: |
| Order accepted | 5,048 | 5,048 | 0 |
| Sold out | 4,990 | 4,990 | 4,990 |

The [verifier](internal/ledgercheck/ledgercheck.go) checks both accounts’ entries and balances after every purchase. All four reconciliation checks passed with zero failed or pending transactions. [Method and limits](DESIGN.md#killing-a-process-at-every-purchase-event)

## How it works

Postgres records each event and its next task atomically. Workers pull leased activities over [gRPC](proto/engine.proto). Durable timers drive retry backoff. An expired worker cannot record a result, but its payment may already have committed. Repeating the same key and request bytes lets the ledger deduplicate the write.

[Design](DESIGN.md) · [Run a purchase manually](DESIGN.md#run-a-purchase-manually) · [Write benchmarks](DESIGN.md#measuring-the-write-path)

- [`./scripts/test-payment.sh`](scripts/test-payment.sh) kills LedgerCore during a write and withholds real commit responses from workers.
- [`./scripts/test-timers.sh`](scripts/test-timers.sh) restarts every process. In [one run](results/timer-recovery.txt), a 16-second timer fired 44.369 ms after its deadline.
- `./scripts/test-history.sh -race` runs integration and replay tests with Go 1.25+ and Docker.
