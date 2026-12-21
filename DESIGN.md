# Workflow history

## What survives a crash

Consider a workflow waiting for a payment activity. Its first two records are durable. A worker wants to append the last two in one transaction.

| Sequence | Event | Data | Resulting status |
| --- | --- | --- | --- |
| 1 | `WorkflowStarted` | Workflow name, code version and input | Running |
| 2 | `ActivityScheduled` | Activity name and input | Waiting |
| 3 | `ActivityCompleted` | Reference to event 2 and result | Running |
| 4 | `WorkflowCompleted` | Workflow result | Completed |

If the worker dies while writing event 3, recovery sees events 1 and 2. If PostgreSQL commits and the worker dies before reporting success, recovery sees all four. When the commit outcome is unknown, retrying the original append at position 2 is safe. Either it commits once or the store returns `ErrConflict`. The caller must then inspect history to learn which decision won. A conflict alone cannot establish that its own batch committed.

## One source of truth

The [schema](internal/history/schema.sql) uses `(workflow_id, seq)` as the primary key. Positions start at 1. A foreign key requires the preceding event in the same workflow, and a trigger rejects updates, deletes and truncation. Timestamps aid inspection. They can tie or go backwards, so only sequence numbers determine order.

The latest event determines status for a sequential workflow. Keeping a separate mutable status row would introduce another value to keep consistent. The primary key already supports an indexed lookup of the last event. Loading the full stream costs linear time and memory, a reasonable trade for short workflows.

### Start identity

`Start` claims position 1. A retry with the same ID, workflow name, code version and input bytes succeeds even after completion. A different request for the ID returns `ErrIDInUse`. The ID identifies one execution for its lifetime.

A new start needs one `INSERT`. On a conflict, a second statement reads the immutable start record. A concurrent insert can commit while the first statement waits on the unique key. A separate read gets a fresh snapshot that includes the winner.

PostgreSQL `json` validates input and preserves the original text. `jsonb` would normalize the representation. The store keeps payloads opaque, including large integer amounts, and compares start inputs exactly. Callers must reuse the same serialized bytes on retry, including whitespace.

### Concurrent appends

`Append` reads the tail at PostgreSQL's default `READ COMMITTED` isolation level. It checks the expected position and validates all transitions before writing. This read can safely happen outside the write transaction because only the suffix can change. Two writers that see the same tail must both insert at the same next position. The unique index makes one wait for the other. If the first commits, the second sees a conflict. If the first rolls back, the second can claim the position.

A single `INSERT` uses PostgreSQL's implicit transaction. This saves the two round trips for `BEGIN` and `COMMIT`. Multiple events still share one explicit transaction, so any failed insert rolls back the whole batch. This relies on the current single-table write. If scheduling an activity later involves a separate task row, both writes must commit together.

This avoids a coordinator lock and a global counter. A PostgreSQL sequence would also consume numbers on rollback, leaving gaps. The startup advisory lock only serializes schema initialization.

## Transition rules

The [Go state machine](internal/history/history.go) checks each append and validates the entire stream again on load. PostgreSQL enforces the structural constraints above. All application writes go through the store. A direct SQL insert that bypasses the transition rules can make a stream unreadable.

| Current status | Accepted event | Next status |
| --- | --- | --- |
| Empty | `WorkflowStarted` | Running |
| Running | `ActivityScheduled` | Waiting |
| Waiting | `ActivityCompleted` or `ActivityFailed` for the open schedule | Running |
| Running | `WorkflowCompleted` | Completed |
| Running | `WorkflowFailed` | Failed |
| Completed or failed | None | Terminal |

Only one activity can be outstanding. Its schedule sequence identifies it even if the same activity runs twice. A late result for the earlier call cannot complete the later call. An activity failure returns control to workflow code so it can choose to retry, compensate or fail.

## Replay contract

The current store reconstructs status. The planned replay runtime will run the version recorded at start from the beginning, compare each requested activity with its recorded schedule and return stored outcomes. This keeps the history inspectable and avoids serializing a live Go stack. Workflow code must keep wall-clock reads, random choices, network calls and unordered map iteration out of its decisions unless their values or order are recorded.

An incompatible change needs a new version. Existing workflows will need their old implementation until they finish. Missing code or a different decision at the same position must stop replay. A version number alone cannot make changed code compatible.

## Failure tests and limits

The [writer tests](internal/history/crash_test.go) use a test-only pgx tracer to suspend a child process after the first insert, just before sending `COMMIT`, or after PostgreSQL confirms it. They also cover a lost response after a single autocommitted insert. The parent waits for that exact point, sends `SIGKILL`, verifies the exit signal and checks the result through an independent connection. A missed kill fails the test.

The [contention test](internal/history/contention_test.go) pauses a writer halfway through recording success. Another writer tries to record failure at the same position. The test waits until `pg_blocking_pids` confirms the second writer is blocked, then checks that an independent reader still sees only the original history. After killing the first writer, it requires the second writer's full batch and verifies every event. This catches accidental partial commits and stalled recovery.

The [runner](scripts/test-history.sh) separately kills PostgreSQL, checks the exit code and restarts it with the same volume. A fresh reader loads the history without running migrations or writing events. The test compares the serialized histories before and after the crash. This assumes durable PostgreSQL settings and surviving storage.

A history transaction cannot atomically include an HTTP request. When a payment commits externally and the worker dies before recording the result, a replacement may run the activity again. The eventual LedgerCore integration must reuse the payment's idempotency key and request body across that uncertainty. The current tests establish local history durability only.

## Measuring the write path

```sh
./scripts/test-history.sh -bench . -benchtime=1000x -count=5
```

The [benchmarks](internal/history/benchmark_test.go) run serially against local PostgreSQL in Docker. `BenchmarkInsert` compares the same insert with explicit transaction commands and with autocommit. `BenchmarkPaymentHistory` writes the four events from the example using `Start`, a one-event `Append` and a two-event `Append`. Neither benchmark runs an activity. Setup and final row count checks are outside the timed loop.

Each line in the [recorded run](results/history-darwin-arm64.txt) reports the mean duration of 1,000 operations. Taking the middle of the five means gives 771,629 ns for the explicit transaction, 295,364 ns for autocommit and 2,118,151 ns for storing the four-event history. The isolated insert comparison measures the cost of extra client round trips on this machine. Network latency and disk sync times affect the result.
