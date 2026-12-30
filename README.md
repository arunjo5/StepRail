# StepRail

StepRail is a durable execution engine in Go. Write a workflow as a function. After a crash, the coordinator rebuilds local variables by replaying PostgreSQL event history. Completed activities return their recorded results.

**[10,038 process kills](results/faults.txt) · 10,038 purchases · zero duplicate postings.** Before restart, [LedgerCore](https://github.com/arunjo5/LedgerCore) showed 1,974 committed transfers or reversals whose receipts were missing from StepRail. Every recovered transaction ID matched.

## Kill a process during a payment

Run from the repository root with Docker Compose on macOS arm64 or Linux. Each command removes its isolated databases on exit.

```sh
./scripts/test-faults.sh -trials 0   # 38 fixed crash cases
./scripts/test-faults.sh             # Fixed cases plus 10,000 randomized kills
./scripts/benchmark.sh               # Throughput and recovery
```

The [saga](examples/payment/saga.go) posts a transfer to a real double-entry ledger. A simulated fulfillment refusal triggers a linked reversal. The [test](cmd/faultcheck) kills the coordinator on both sides of every history write and the worker before and after each activity. It verifies both accounts’ entries and balances after every purchase.

## What happens when a receipt is lost

PostgreSQL commits each event and its next task together. Workers pull leased activities over gRPC. Durable timers drive retries. If a worker dies after the ledger commits, its replacement repeats the request with the same key and bytes to recover the original receipt. The old attempt can no longer record a result.

## Local measurements

Increasing [parallel replay](DESIGN.md#parallel-decisions) from one to eight decision loops raised median throughput **2.33×**, from **239.15 to 557.21 completed purchases/s**. The [Apple M5 Pro run](results/benchmark-darwin-arm64.txt) used eight workers, 32 clients and two PostgreSQL databases in Docker.

| Process killed after LedgerCore commits | Lease | p95 to final receipt |
| --- | ---: | ---: |
| Worker holding the receipt | 3 s (default) | 3.104 s |
| Worker at the same point | 100 ms | 177 ms |
| Coordinator before saving the receipt | 3 s | 3.102 s |
| Coordinator after saving the receipt | 3 s | 70.9 ms |

Each row covers 300 kills. Once StepRail saves the receipt, replay can continue without waiting for lease expiry.

[Benchmark method](DESIGN.md#payment-benchmarks) · [Replay and versioning](DESIGN.md#deterministic-replay) · [Failure limits](DESIGN.md#killing-a-process-at-every-purchase-event) · [Run a purchase](DESIGN.md#run-a-purchase-manually)
