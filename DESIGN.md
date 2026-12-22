# Durable execution and replay

## Atomic history writes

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

## Deterministic replay

The [payment workflow](examples/replay/payment.go) keeps an authorization ID in a local variable. Saving that variable in a checkpoint would require choosing restart points, serializing enough state to reconstruct control flow and migrating that state when the function changes. Instead, StepRail records the inputs and outcomes that drove the function. A new process can reconstruct the local variable by running the same code from the beginning.

The tradeoff is replay cost. Each pass reads and validates the full history and reexecutes the workflow logic. For a sequential workflow with constant work per call, a pass over *n* events takes linear time and space. Replaying after every result makes the total work quadratic over a long execution. This implementation favors short workflows and keeps the original event history available for inspection.

### From a recorded result to a new decision

The [demo](examples/replay/main.go) uses two activities. The workflow requests them and the demo supplies their outcomes. Only the simulated authorization activity generates a random token.

| Last durable event | What the next replay does |
| --- | --- |
| 1. Workflow starts with 2,500 cents | Proposes an `authorize` schedule for 2,500 cents |
| 2. Authorization scheduled | Checks the request and waits for its outcome |
| 3. Authorization succeeds with token A | Reconstructs the local variable A and proposes `capture(A)` |
| 4. Capture scheduled | Checks both requests and waits |
| 5. Capture succeeds with a receipt | Proposes workflow completion with that receipt |
| 6. Workflow completes | Verifies both requests and the terminal result, then returns no work |

The script kills the workflow process after event 3, checks the exit signal, then kills PostgreSQL and starts it on the same volume. A fresh process knows only the workflow ID, code and database address. It must propose capture with the recorded token. The same run tests an incompatible change from 2,500 to 2,501 cents against the finished history. Replay stops at the authorization request, before consuming its result.

### One decision per pass

[`Registry.Replay`](internal/workflow/replay.go) accepts a snapshot, validates its sequence and transitions, and looks up the exact name and version from the start event. It creates a fresh cursor after event 1. The workflow context holds no activity functions or database handles.

- On an activity call, compare its name and serialized input with the next schedule. A matching outcome returns the recorded value or an `ActivityError` that workflow code can handle. Identical calls at different positions consume distinct outcomes.
- At the end of the recorded prefix, a new call proposes one schedule. An existing schedule without an outcome suspends execution without proposing another event.
- A workflow return proposes completion or failure. An existing terminal event must match the kind and payload. An early return, extra call, different argument or different final result produces `ErrNondeterminism` at the first conflicting sequence. Diagnostics omit payloads.

[`Registry.Advance`](internal/workflow/advance.go) loads the snapshot, replays it and appends the proposal using the original last sequence. A competing writer can win between the read and the append. The loser gets `ErrConflict` and must reload before making another decision. The [race test](internal/workflow/integration_test.go) forces this interleaving for both scheduling and completing a workflow.

### How an ordinary Go call suspends

A pending call cannot return an ordinary error because the workflow might interpret it as a declined payment. A private panic unwinds the synchronous call stack to the replay boundary. The cursor retains the first suspension or replay error so an accidental recovery cannot convert it into completion. The next pass starts with a new stack. No goroutine stays parked between decisions.

A returned workflow error becomes a `WorkflowFailed` event containing its message. A workflow panic, missing code or JSON conversion failure is an engine error. It produces no event, leaving the history available for a corrected deployment. Typed decoders reject unknown struct fields and top-level nulls for value types. Workflows must validate domain constraints such as required nested fields and positive amounts.

### Determinism and deployments

Workflow functions run as trusted Go code. Keep external effects, wall-clock reads, random draws and mutable process state in activities. Sort map keys before using iteration order to make decisions. Use the context synchronously. Avoid goroutines, blocking calls, `recover`, `runtime.Goexit` and activity calls in deferred functions. Defers run on every suspension and can mask a panic.

Commands use exact JSON bytes from Go's JSON encoder. Keep field order, tags, custom marshalers and returned error text stable. Replay detects changes that affect a recorded command or terminal result. It cannot detect unrecorded side effects, prove arbitrary Go code deterministic or compare decisions beyond the recorded prefix.

The [registry](internal/workflow/registry.go) rejects duplicate name/version pairs. Register incompatible changes under a new version and keep old implementations available while their executions are live. Existing workflows never fall through to the latest code. For a compatibility check, load saved histories and call `Replay` with the candidate implementation registered under the recorded version in a separate registry. This check does not append its proposals.

The [prefix test](internal/workflow/prefix_test.go) constructs valid histories independently, then checks the next command and immutability at every stopping point. Its seeds include all success and failure combinations for four calls. To explore longer sequences, run the Go fuzzer.

```sh
go test ./internal/workflow -run '^$' -fuzz '^FuzzReplayPrefixes$' -fuzztime 20s
```

## Failure tests and limits

The [writer tests](internal/history/crash_test.go) use a test-only pgx tracer to suspend a child process after the first insert, just before sending `COMMIT`, or after PostgreSQL confirms it. They also cover a lost response after a single autocommitted insert. The parent waits for that exact point, sends `SIGKILL`, verifies the exit signal and checks the result through an independent connection. A missed kill fails the test.

The [contention test](internal/history/contention_test.go) pauses a writer halfway through recording success. Another writer tries to record failure at the same position. The test waits until `pg_blocking_pids` confirms the second writer is blocked, then checks that an independent reader still sees only the original history. After killing the first writer, it requires the second writer's full batch and verifies every event. This catches accidental partial commits and stalled recovery.

The [runner](scripts/test-history.sh) separately kills PostgreSQL, checks the exit code and restarts it with the same volume. A fresh reader loads the history without running migrations or writing events. The test compares the serialized histories before and after the crash. This assumes durable PostgreSQL settings and surviving storage.

A history transaction cannot atomically include an HTTP request. When a payment commits externally and the worker dies before recording the result, a replacement may run the activity again. The eventual LedgerCore integration must reuse the payment's idempotency key and request body across that uncertainty. The current proof covers durable history and reuse of recorded results. An activity that succeeded externally but has no durable outcome can still run again.

## Measuring the write path

```sh
./scripts/test-history.sh -bench . -benchtime=1000x -count=5
```

The [benchmarks](internal/history/benchmark_test.go) run serially against local PostgreSQL in Docker. `BenchmarkInsert` compares the same insert with explicit transaction commands and with autocommit. `BenchmarkPaymentHistory` writes the four events from the example using `Start`, a one-event `Append` and a two-event `Append`. Neither benchmark runs an activity. Setup and final row count checks are outside the timed loop.

Each line in the [recorded run](results/history-darwin-arm64.txt) reports the mean duration of 1,000 operations. Taking the middle of the five means gives 771,629 ns for the explicit transaction, 295,364 ns for autocommit and 2,118,151 ns for storing the four-event history. The isolated insert comparison measures the cost of extra client round trips on this machine. Network latency and disk sync times affect the result.
