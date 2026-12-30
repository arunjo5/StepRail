# Durable execution and replay

[Payment safety](#what-prevents-a-duplicate-posting) · [Crash tests](#killing-a-process-at-every-purchase-event) · [Parallel decisions](#parallel-decisions) · [Replay](#deterministic-replay) · [Versioning](#determinism-and-deployments) · [Benchmarks](#payment-benchmarks)

## Payment saga against LedgerCore

Consider a payment that committed just before the worker died. StepRail still has only an `ActivityScheduled` record. From this history alone the replacement cannot distinguish a lost response from a request that never reached the ledger. Checking the balance is also inconclusive because unrelated purchases may affect it. The replacement sends the same request again.

The [purchase workflow](examples/payment/saga.go) performs one USD transfer, asks a simulated fulfillment activity to accept or refuse the order, then returns a paid receipt or compensates. Only a confirmed posting followed by a recorded `sold_out` decision authorizes compensation. The refusal is stable across redelivery. A real fulfillment provider would need its own idempotent operation and a way to resolve uncertain responses.

Compensation is a separate transaction. The first posting remains visible. A compensated receipt names both the posting and the opposite transaction. If the ledger rejects the reversal, the workflow fails with the original transaction ID and identifies the outstanding compensation. An unresolved fulfillment error also reports the transaction for investigation. Neither case reports a refund.

### What prevents a duplicate posting

The [HTTP adapter](internal/ledger/client.go) uses a key of the form `steprail:v1:<SHA-256 of workflow ID>:<post or reverse>:<generation>`. The workflow ID identifies one purchase for its lifetime. This saga has exactly one logical posting and at most one reversal. A saga with several separate charges would need a stable identifier for each.

The first generation is zero. A delivery attempt, worker, new schedule or timeout never changes the key. The schedule stores the original JSON bytes and the transfer fields. Replay compares both and the worker checks that it can still reproduce those bytes before sending. An amount change under the same workflow ID is rejected at start. LedgerCore separately checks the raw body for a posting and the original transaction ID for a reversal.

| Observation | Workflow decision |
| --- | --- |
| HTTP 201 with the matching committed transaction and both signed entries | Accept the ID, including a cached reply |
| Lost reply, timeout, HTTP 5xx, invalid receipt or `in_progress` | Use a durable timer and try the identical key and bytes |
| HTTP 409 with `prior_attempt_failed` | Record that result, then schedule the next generation |
| Direct rejection such as overdraft or unknown account | Stop and report the rejection |
| Key conflict | Stop for reconciliation without issuing a replacement key |

[LedgerCore's write path](https://github.com/arunjo5/LedgerCore/blob/63c6a60e5bb36d142704b1ee3351b3793d8eab71/internal/ledger/transactions.go) first reserves a unique key with a pending intent. It commits both entries and the cached response in one transaction. [Database triggers](https://github.com/arunjo5/LedgerCore/blob/63c6a60e5bb36d142704b1ee3351b3793d8eab71/migrations/0002_invariants.sql) make failed and committed states terminal. On startup the single server [fails abandoned intents](https://github.com/arunjo5/LedgerCore/blob/63c6a60e5bb36d142704b1ee3351b3793d8eab71/internal/ledger/reconcile.go).

That gives the safety argument. Within one generation the unique key permits one commit. A successor is allowed only when its predecessor can never commit. A late worker can only resubmit its own generation. It cannot increment the counter because only replay of a recorded outcome can do that. Together these rules allow at most one committed posting and at most one committed reversal per purchase.

Progress needs a reachable ledger, retained keys, surviving storage and a valid transfer. There is no atomic commit across the two databases. Each ledger observation has a 12-second schedule timeout and a six-second HTTP budget. Uncertain results stay open with backoff from 250 ms to five seconds. An extended outage grows history.

The test creates fresh accounts without overdraft protection so the debit account can start at zero. A failed intent identifies no cause, so a lost decline followed by `prior_attempt_failed` can cause a fresh evaluation. A product requiring permanent declines would also need durable decline reasons.

### Crash boundaries

The [Compose overlay](compose.ledger.yaml) builds a pinned, unmodified LedgerCore. Losing an HTTP caller can cancel its server-side database context after intent creation and prevent failure cleanup. A pending row can then survive until ledger startup recovery. The local proxy buffers the request and keeps the upstream call alive across client disconnects. It performs no retries. It shares a container with LedgerCore, so losing that container runs startup recovery when it restarts. A stranded intent in an independently operated ledger still needs ledger-side recovery. StepRail never infers failure from elapsed time.

The [proof script](scripts/test-payment.sh) checks each SIGKILL exit code. A [test proxy](cmd/ledgercheck/gate.go) withholds the entire 201 response until the worker dies. The replacement must report a cached response with the identical transaction ID. To hit the earlier intent window, the harness temporarily holds a SHARE lock on the isolated ledger's entries table. It verifies the blocking relationship and the pending ID before killing a process. The lock injects a delay without changing any ledger data.

The [five targeted cases](results/payment-recovery.txt) exercise LedgerCore and worker failures. Each case also resubmits the same workflow and rejects a one-cent change. They complement the broader StepRail process tests below.

### Killing a process at every purchase event

Run from the repository root with Docker Compose. The [script](scripts/test-faults.sh) creates a fresh project, builds the pinned ledger and removes both databases on exit.

```sh
./scripts/test-faults.sh -trials 0             # Fixed cases only
./scripts/test-faults.sh                       # Fixed cases, then 10,000 seeded trials
./scripts/test-faults.sh -seed 42 -trial 150   # One random case in isolation
```

The [supervisor](cmd/faultcheck/trial.go) starts the Go coordinator and worker as separate Linux processes connected over gRPC. Only one receives a [test hook](cmd/faultcheck/boundary.go). Its peer stays alive and reconnects or waits for a new worker. Each purchase gets fresh accounts. Sixteen purchases can run in parallel, each with its own StepRail schema and a 100 ms lease. Use `-parallel 1` to run serially.

| History position | Paid | Compensated |
| --- | --- | --- |
| 1 | Start | Start |
| 2 → 3 | Schedule post → transaction ID | Schedule post → transaction ID |
| 4 → 5 | Schedule fulfillment → accepted | Schedule fulfillment → sold out |
| 6 | Complete | Schedule reversal |
| 7 → 8 | | Reversal ID → complete |

The fixed matrix kills the coordinator on **both sides of all 14 event writes**. Start uses one autocommitted insert. For all other events the supervisor checks that PostgreSQL has an open transaction after the insert and before `COMMIT`. The other cut is after acknowledgment, before the caller can act on it. The tracer matches the workflow, sequence, successful insert and connection. A single coordinator connection prevents the next decision from overtaking the hook. The supervisor also kills the worker **after claim and after handler return** for all five activity calls, before any completion RPC. That gives 28 coordinator and 10 worker cases.

The [random campaign](cmd/faultcheck/main.go) varies the path, amount, victim, execution point and delay. Some kills race a live commit or handler. The hook lets that operation run and holds the next step if it finishes first. The supervisor measures what survived. A race counts as an attempt to interrupt that operation, which may already have finished. Random trials always target unfinished purchases. The seed and trial number reproduce the plan. OS scheduling, transaction IDs and race winners vary.

#### What must survive a kill

1. The supervisor requires the selected hook and an actual `SIGKILL` wait status. A missed hook, early exit or 20-second trial timeout fails the run.
2. A commit in flight may land after process death. The supervisor waits for the old PostgreSQL backend to exit, then checks the [durable prefix and task](cmd/faultcheck/snapshot.go) from an independent connection. Only a commit race allows two possible prefix lengths. It reads the debit account from LedgerCore **before launching the replacement**, retaining any visible posting and reversal IDs.
3. The replacement receives no workflow state. A lost first insert requires resubmission of the original start request. Otherwise the durable task drives progress. The test never shortens a recorded lease. All original events must be unchanged, with no tasks left after completion.
4. The [history check](cmd/faultcheck/history.go) compares the purchase to the expected commands, outcomes and receipt, then replays each prefix. Replay alone would accept a worker that incorrectly reported success on a sold-out order. The [ledger check](internal/ledgercheck/ledgercheck.go) matches the receipt to any previously observed IDs, both sides of each transaction, the reversal link, both account histories and balances. It requests up to three entries per account because even a refunded order can have only two. An extra payment and matching refund cannot hide behind a zero balance.
5. After all processes stop, the supervisor checks exact transaction counts, zero failed or pending intents and LedgerCore reconciliation. The [recorded output](results/faults.txt) separates fixed and random cases. Each histogram starts at zero durable events.

**Scope.** The matrix covers both normal purchase paths with a healthy ledger and durable storage. The random campaign injects one StepRail process death per purchase. It cannot exhaust arbitrary interleavings, repeated outages or storage loss. The targeted payment tests cover ledger crashes and blocked requests. The [timer test](scripts/test-timers.sh) covers a full restart.

### Run a purchase manually

Use a recent Docker Compose with BuildKit. The first build fetches the pinned public LedgerCore source. The example uses a separate project with a local, unauthenticated endpoint.

```sh
demo_cluster() { docker compose -p steprail-demo -f compose.yaml -f compose.ledger.yaml "$@"; }
demo_cluster up --build -d --wait --scale worker=2
read -r from to <<<"$(demo_cluster exec -T coordinator /ledgercheck setup)"
demo_cluster exec -T coordinator /steprail -id order-1 -from "$from" -to "$to" -cents 2500 run
demo_cluster exec -T coordinator /steprail -id order-2 -from "$from" -to "$to" -cents 2500 -sold-out run
demo_cluster down
```

These commands use Bash or zsh. Compose preserves both volumes. Use new IDs for new orders. The base Compose file alone runs the simulated payment examples below.

## Atomic history writes

Consider a workflow waiting for a payment activity. Its first two records are durable. In the [storage crash test](internal/history/crash_test.go), a local writer appends the last two in one transaction.

| Sequence | Event | Data | Resulting status |
| --- | --- | --- | --- |
| 1 | `WorkflowStarted` | Workflow name, code version and input | Running |
| 2 | `ActivityScheduled` | Activity name and input | Waiting |
| 3 | `ActivityCompleted` | Reference to event 2 and result | Running |
| 4 | `WorkflowCompleted` | Workflow result | Completed |

If the writer dies while writing event 3, recovery sees events 1 and 2. If PostgreSQL commits and the writer dies before reporting success, recovery sees all four. When the commit outcome is unknown, retrying the original append at position 2 is safe. Either it commits once or the store returns `ErrConflict`. The caller must then inspect history to learn which decision won. A conflict alone cannot establish that its own batch committed.

In the [running cluster](#distributed-execution), the coordinator commits event 3 together with a task to replay the workflow. If it crashes before event 4, a replacement can claim that task and determine how the workflow should end.

## One source of truth

The [schema](internal/history/schema.sql) uses `(workflow_id, seq)` as the primary key. Positions start at 1. A foreign key requires the preceding event in the same workflow, and a trigger rejects updates, deletes and truncation. Timestamps aid inspection. They can tie or go backwards, so only sequence numbers determine order.

The latest event determines status for a sequential workflow. Keeping a separate mutable status row would introduce another value to keep consistent. The primary key already supports an indexed lookup of the last event. Loading the full stream costs linear time and memory, a reasonable trade for short workflows.

### Start identity

`Start` claims position 1. A retry with the same ID, workflow name, code version and input bytes succeeds even after completion. A different request for the ID returns `ErrIDInUse`. The ID identifies one execution for its lifetime.

A new start needs one `INSERT`. On a conflict, a second statement reads the immutable start record. A concurrent insert can commit while the first statement waits on the unique key. A separate read gets a fresh snapshot that includes the winner.

PostgreSQL `json` validates input and preserves the original text. `jsonb` would normalize the representation. The store keeps payloads opaque, including large integer amounts, and compares start inputs exactly. Callers must reuse the same serialized bytes on retry, including whitespace.

### Concurrent appends

`Append` reads the tail at PostgreSQL's default `READ COMMITTED` isolation level. It checks the expected position and validates all transitions before writing. This read can safely happen outside the write transaction because only the suffix can change. Two writers that see the same tail must both insert at the same next position. The unique index makes one wait for the other. If the first commits, the second sees a conflict. If the first rolls back, the second can claim the position.

A single `INSERT` uses PostgreSQL's implicit transaction. This saves the two round trips for `BEGIN` and `COMMIT`. Multiple events still share one explicit transaction, so any failed insert rolls back the whole batch. The task projection runs inside the inserting statement. A trigger failure rolls back the event too.

This avoids a coordinator lock and a global counter. A PostgreSQL sequence would also consume numbers on rollback, leaving gaps. The startup advisory lock only serializes schema initialization.

## Distributed execution

The coordinator runs workflow code and owns the database connections. Workers pull activities over [gRPC](proto/engine.proto), advertising the names they can execute. Each worker runs one handler at a time. A worker can disappear without unregistering, and the coordinator keeps no membership list to reconstruct. JSON travels as bytes to preserve the input encoding and integer precision.

### Atomic handoff

Publishing a task after committing its schedule leaves a crash window. Publishing first can expose work whose transaction later rolls back. Instead, an [insert trigger](internal/history/tasks.sql) updates a small table in the same PostgreSQL transaction as the immutable event. A reader can see either side of the handoff, never an intermediate state.

| History tail | Row in `workflow_tasks` | Who can claim it |
| --- | --- | --- |
| Workflow started, activity resolved or timer fired | Decision at this sequence | Coordinator |
| Activity scheduled | Named activity, optional fixed deadline | Worker with that handler before expiry |
| Timer started | Wait until a fixed deadline | Coordinator deadline scan |
| Workflow completed or failed | No row | Nobody |

The one-row-per-workflow design relies on sequential execution. The row points to the input in history. Delivery changes the owner, lease expiry and attempt. The activity deadline stays fixed. A migration backfills the last event for each existing execution once, including any pending schedule. Later startups preserve live claims. Replaying a workflow requires only the event stream.

The [decision loop](internal/coordinator/decisions.go) scans at startup, drains runnable work and checks again after idle periods. A local wake-up after a start or completion reduces latency. A lost notification costs at most the next polling interval when idle. Replay runs without holding a database transaction. A replay error leaves history intact and the decision becomes eligible again when its lease expires. Workflow code must be trusted and terminate or suspend so a blocked function cannot stall the decision loop.

### Parallel decisions

A paid purchase requires three replays. The coordinator schedules the posting, schedules fulfillment after the receipt arrives, then finishes the workflow. One decision loop waits for a claim, history read and durable write before taking the next task. Adding activity workers cannot overlap those waits.

The coordinator defaults to one loop. Set `STEPRAIL_DECISIONS=8` in Compose or pass `-decisions 8` to the executable to let independent workflows make progress concurrently. The limit is 64 loops per process. Each loop claims one task when free. All loops share the connection pool, registry and one deadline scanner. A slow replay occupies one slot, as the [concurrency test](internal/coordinator/decisions_test.go) demonstrates. More loops also increase database contention.

Within one workflow, the task row still identifies a single decision or activity. A paused decision may resume after another loop reclaims its lease. Both loops share a coordinator ID. The attempt number distinguishes them and prevents the stale one from appending.

### Leases and stale results

1. A [claim](internal/history/tasks.go) chooses ready work ordered by availability and workflow ID. `FOR UPDATE SKIP LOCKED` lets another poller take unrelated work. One statement sets the owner, increments the attempt and moves `available_at` to the lease expiry. An earlier activity deadline takes precedence. No row lock is held while the activity runs.
2. PostgreSQL's clock determines eligibility and expiration. The default lease is three seconds. The coordinator renews long decisions and a [worker](internal/worker/worker.go) sends a heartbeat after one third of each lease. The worker budgets time from when it sent the request, so network latency consumes part of its budget. An uncertain renewal cancels the handler. Handlers must honor their context.
3. A heartbeat or completion must match the workflow ID, sequence, worker ID and attempt. The store locks that row before testing the deadline. A late result cannot win by arriving before expiry and waiting on a lock until after it. `Finish` holds the lock through the history insert and task update. Expired attempts and already consumed completions return gRPC `FailedPrecondition`.
4. If the response to a completion is lost, the worker polls again. A committed result has already advanced the workflow. An uncommitted result leaves the schedule available for redelivery after expiration. A returned handler error is a recorded business failure. A panic, malformed output or transport error leaves the outcome uncertain.

For example, a worker can lose the lease for event 2 on attempt 1, then reclaim event 2 with the same worker ID on attempt 2. The old request has the correct history position and owner. The attempt number still rejects it. This is why checking the last history sequence alone is insufficient for distributed execution. The coordinator commits through `Finish`. The simpler `Append` and `Registry.Advance` interfaces are for trusted local use outside a running cluster.

For the built-in activity retry policy, a handler sees the workflow ID and **first schedule sequence**. The purchase saga uses its own explicit identity across separate calls to the ledger. A retry can have a new schedule, and a worker can change during delivery. Neither change should create a new external idempotency key. Leasing limits whose result is accepted. A remote service still needs its own idempotency guarantee to prevent duplicate effects.

## Durable timers and retries

The [scheduled payment](examples/payment/scheduled.go) adds a delay and a retry policy in version 2. Version 1 remains registered for existing payments. A workflow expresses both waits in ordinary Go.

```go
workflow.Sleep(ctx, in.After)
authorization, err := workflow.ActivityWithOptions[string](ctx, "authorize", in.Cents, workflow.ActivityOptions{
    Timeout: 2 * time.Second, MaxAttempts: 3,
    InitialBackoff: time.Second, MaxBackoff: 2 * time.Second,
})
```

### Which clock decides

`Sleep` proposes a `TimerStarted` event and suspends. The database computes the deadline from the event's original `recorded_at` plus the delay. The [task projection](internal/history/tasks.sql) persists that timestamp atomically with the event. A restart keeps the original deadline, including time spent offline. No goroutine or worker has to stay alive for an individual timer.

One [coordinator loop](internal/coordinator/decisions.go) scans at startup and every 50 ms, independently of workflow replay. A partial index contains only tasks with deadlines. [FireDue](internal/history/tasks.go) locks up to 64 due rows using `SKIP LOCKED` and inserts their outcomes in a single statement. The coordinator drains additional batches immediately. A crash before commit leaves the same deadlines available. After commit each outcome has already replaced its wait with a decision. Replay consumes `TimerFired` and proceeds without reading a clock.

PostgreSQL wall time is authoritative. A clock adjustment changes when a deadline becomes eligible. The scan interval affects latency and is no upper bound under load or during an outage. Timers and timeout settings use positive whole milliseconds. Invalid settings stop replay before issuing work.

### Lease expiry, timeout and retry

| What happened | Durable change | What runs next |
| --- | --- | --- |
| Worker stopped renewing a lease | No new event | Another delivery of the same schedule |
| Schedule reached its timeout, even without a worker | `ActivityTimedOut` | Replay applies the retry policy |
| Handler returned an error | `ActivityFailed` | Replay applies the retry policy |
| Handler succeeded in time | `ActivityCompleted` | Replay returns the value to Go code |

`Timeout` limits one schedule from creation through queueing and execution. A heartbeat extends only the lease. The worker receives the remaining budget at poll time and deducts transit time by counting from the request send. Handler cancellation is cooperative. The database enforces the deadline independently, even if a handler ignores cancellation.

A completion wins if it locks the current task and passes both time checks before expiry. It holds that lock through commit, so the scanner skips the row. If the worker gets the lock too late, the store rejects its result even if the scanner has yet to run. Only the scanner can record timer firings and timeouts. The [contention tests](internal/history/deadlines_test.go) use PostgreSQL's lock graph to prove that claims, heartbeats and completions actually waited across a deadline.

[Replay](internal/workflow/commands.go) counts recorded outcomes. Zero or one `MaxAttempts` gives one schedule. A higher limit includes the first schedule and requires initial and maximum backoffs. Each retry waits using the same durable timer. The delay doubles up to the cap, with integer arithmetic that cannot overflow. Exhaustion returns the final `ActivityError` or `ActivityTimeoutError`. This opt-in policy retries every recorded failure. Use a single attempt for permanent business declines.

In the [restart run](results/timer-recovery.txt), authorization schedules 4, 8 and 12 all identify the same call. Each lease uses its current sequence so a late reply for 4 cannot complete 12. The handler always sees 4 in `Task.ScheduledSeq`. A separate call with identical input gets its own identity. A timeout says nothing about whether an external service already committed an effect.

The migration keeps existing leases and gives earlier schedules zero-valued options. Upgrade coordinators and workers together before using the new policy. Older workers lack the original sequence and timeout fields. Replay compares the full policy at the first schedule, even if it succeeded immediately. A change to a recorded delay or policy needs a new workflow version.

### Run and inspect a cluster

Use `docker compose up --build -d --wait --scale worker=2`. The coordinator listens on port 7233 inside the Compose network. Use `docker compose port coordinator 7233` for the dynamically assigned loopback address. The RPCs use plaintext and assume a trusted local network.

```sh
docker compose exec -T coordinator /steprail -id demo-1 -cents 2500 start
docker compose exec -T coordinator /steprail -id demo-1 status
docker compose exec -T coordinator /steprail -id demo-1 wait
docker compose logs worker
docker compose down
```

Add `-after 5s` before `start` to select version 2 with a five-second delay. While waiting, `status` includes the deadline in UTC. The client command `run` combines `start` and `wait`. A client deadline ends the wait while the durable execution continues. `cmd/coordinator`, `cmd/worker` and `cmd/steprail` also build locally with `go build -o bin/ ./cmd/...`. Only the coordinator needs `DATABASE_URL`.

The generated Go bindings are included. To regenerate with protoc and the Go plugins installed, run the following from the repository root.

```sh
protoc -I . --go_out=. --go_opt=module=execengine \
  --go-grpc_out=. --go-grpc_opt=module=execengine proto/engine.proto
```

## Transition rules

The [Go state machine](internal/history/history.go) checks each append and validates the entire stream again on load. PostgreSQL enforces the structural constraints above. All application writes go through the store. A direct SQL insert that bypasses the transition rules can make a stream unreadable.

| Current status | Accepted event | Next status |
| --- | --- | --- |
| Empty | `WorkflowStarted` | Running |
| Running | `ActivityScheduled` | Waiting |
| Waiting | `ActivityCompleted`, `ActivityFailed` or `ActivityTimedOut` for the open schedule | Running |
| Running | `TimerStarted` | Sleeping |
| Sleeping | `TimerFired` for the open timer | Running |
| Running | `WorkflowCompleted` | Completed |
| Running | `WorkflowFailed` | Failed |
| Completed or failed | None | Terminal |

Only one activity or timer can be outstanding. Each outcome references the sequence of its schedule. A failure returns control to workflow code after any configured retries.

## Deterministic replay

The [payment workflow](examples/payment/workflow.go) keeps an authorization ID in a local variable. Saving that variable in a checkpoint would require choosing restart points, serializing enough state to reconstruct control flow and migrating that state when the function changes. Instead, StepRail records the inputs and outcomes that drove the function. A new process can reconstruct the local variable by running the same code from the beginning.

The tradeoff is replay cost. Each pass reads and validates the full history and reexecutes the workflow logic. For a sequential workflow with constant work per call, a pass over *n* events takes linear time and space. Replaying after every result makes the total work quadratic over a long execution. This implementation favors short workflows and keeps the original event history available for inspection.

### From a recorded result to a new decision

The [standalone replay example](examples/replay/main.go) uses two activities. The workflow requests them and the demo supplies their outcomes. Only the simulated authorization activity generates a random token.

| Last durable event | What the next replay does |
| --- | --- |
| 1. Workflow starts with 2,500 cents | Proposes an `authorize` schedule for 2,500 cents |
| 2. Authorization scheduled | Checks the request and waits for its outcome |
| 3. Authorization succeeds with token A | Reconstructs the local variable A and proposes `capture(A)` |
| 4. Capture scheduled | Checks both requests and waits |
| 5. Capture succeeds with a receipt | Proposes workflow completion with that receipt |
| 6. Workflow completes | Verifies both requests and the terminal result, then returns no work |

The [history test script](scripts/test-history.sh) kills the workflow process after event 3, checks the exit signal, then kills PostgreSQL and starts it on the same volume. A fresh process knows only the workflow ID, code and database address. It must propose capture with the recorded token. The same run tests an incompatible change from 2,500 to 2,501 cents against the finished history. Replay stops at the authorization request, before consuming its result.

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

Activity compatibility is separate. A worker advertises activity names, and a schedule can outlive a deployment. For an incompatible activity change, give the new handler a new name and keep the previous handler available until old workflows drain. An outstanding payment must retain its original request bytes and effect key across redelivery.

The [prefix test](internal/workflow/prefix_test.go) constructs valid histories independently, then checks the next command and immutability at every stopping point. Its seeds include all success and failure combinations for four calls. To explore longer sequences, run the Go fuzzer.

```sh
go test ./internal/workflow -run '^$' -fuzz '^FuzzReplayPrefixes$' -fuzztime 20s
```

## Failure tests and limits

The [timer test](scripts/test-timers.sh) submits two payments and kills PostgreSQL, the coordinator and the worker while both workflows sleep. It recreates all containers from the database volume and compares the saved deadlines before starting the coordinator. One timer is overdue. The other must fire at its original deadline. The test holds back the worker for two authorization timeouts, then kills the coordinator again during the second backoff. It checks both complete histories, the retry inputs and identities, and the empty task table.

The script rejects any early firing. It allows one second of lateness while online and two seconds from the database clock reading just before starting the replacement coordinator for the overdue timer. The raw output also reports lateness from the original deadline, including downtime. These are local test tolerances. The [gRPC retry test](internal/coordinator/retry_test.go) separately runs a handler through its deadline, discards its late receipt, records a failure on the next attempt and succeeds on the third.

The [cluster test](scripts/test-cluster.sh) submits one payment to a fresh Docker Compose project. With a one-second lease, it waits for both a running handler and a confirmed renewal, kills the first worker, and checks that the second worker acquires authorization at sequence 2 on attempt 2. It kills the coordinator during capture, waits for the lease to expire in PostgreSQL and starts the same coordinator container again. The survivor must reconnect and acquire sequence 4 on attempt 2. Both kills must exit with code 137. The final check compares the six events, schedule references, authorization token, receipt, client result and empty task table. The activities are simulated.

[Coordinator tests](internal/coordinator/server_test.go) exercise the RPC protocol with PostgreSQL, including a failed payment and the recovery of an abandoned decision. A [two-worker test](internal/coordinator/parallel_test.go) blocks one activity until an unrelated workflow finishes on the other worker. [Worker tests](internal/worker/worker_test.go) use a virtual clock to check heartbeats, cancellation, lost replies and reconnection backoff. [Store tests](internal/history/tasks_test.go) cover live migration, concurrent claiming and stale attempts.

The [writer tests](internal/history/crash_test.go) use a test-only pgx tracer to suspend a child process after the first insert, just before sending `COMMIT`, or after PostgreSQL confirms it. They also cover a lost response after a single autocommitted insert. The parent waits for that exact point, sends `SIGKILL`, verifies the exit signal and checks the result through an independent connection. A missed kill fails the test.

The [contention test](internal/history/contention_test.go) pauses a writer halfway through recording success. Another writer tries to record failure at the same position. The test waits until `pg_blocking_pids` confirms the second writer is blocked, then checks that an independent reader still sees only the original history. After killing the first writer, it requires the second writer's full batch and verifies every event. This catches accidental partial commits and stalled recovery.

The [runner](scripts/test-history.sh) separately kills PostgreSQL, checks the exit code and restarts it with the same volume. A fresh reader loads the history without running migrations or writing events. The test compares the serialized histories before and after the crash. This assumes durable PostgreSQL settings and surviving storage.

## Payment benchmarks

```sh
./scripts/benchmark.sh                # Full report on stdout
./scripts/benchmark.sh throughput     # Compare one and eight decision loops
./scripts/benchmark.sh recovery       # Kill one process per purchase
./scripts/benchmark.sh smoke          # Small functional check without performance summaries
```

The [script](scripts/benchmark.sh) needs Docker Compose and BuildKit. It creates isolated volumes for each throughput configuration and another pair for recovery. The [raw report](results/benchmark-darwin-arm64.txt) includes hardware, software versions, the LedgerCore revision and PostgreSQL durability settings. Both databases must have `fsync`, `synchronous_commit` and `full_page_writes` on. Use the results only if the command exits successfully and every configuration reports `PASS`.

### Completed purchases per second

The [load generator](cmd/faultcheck/throughput.go) calls one coordinator over gRPC. Eight worker processes share the activity queue. Each order transfers 1,250 USD cents between two fresh accounts and completes simulated fulfillment. Each successful purchase produces six events, including both activity outcomes. The ledger, both databases, coordinator, workers and load generator share the same host.

The script tests one loop, then eight, then repeats the comparison in reverse order. Each of the four runs starts with fresh volumes and 200 warmup purchases followed by five batches of 3,000. History accumulates across batches within each run. Up to 32 clients share a connection, each starting another workflow only after seeing its previous terminal receipt. The monotonic clock starts before the first submission and stops after the last receipt. This includes filling and draining the batch, plus `Describe` calls that read the whole history and wait 15 ms between incomplete replies. Each rate is 3,000 divided by the full batch duration in seconds. The script prints each run’s five rates and their median.

Creating accounts and independently checking results happen outside the clock. Each batch must pass replay, exact receipt, ledger entry, balance, history count and empty task checks. The final ledger audit includes warmup. An RPC error, a 30-second purchase timeout or any discrepancy fails the run. These are local closed-loop measurements with independent accounts. Hot accounts, longer workflows, remote services and unbounded arrivals would change the workload.

| Run order on Apple M5 Pro | Decision loops | Median purchases/s | Min–max |
| ---: | ---: | ---: | ---: |
| 1 | 1 | 239.21 | 216.52–247.04 |
| 2 | 8 | 493.31 | 363.38–710.99 |
| 3 | 8 | 561.87 | 465.77–779.05 |
| 4 | 1 | 239.09 | 223.60–248.82 |

To reproduce the combined median, group the `round=` lines by decision count. Sort each set of ten rates and average positions five and six. For one loop, the middle rates are 239.09 and 239.21. For eight loops, they are 552.55 and 561.87. The medians are **239.15** and **557.21** completed purchases/s, a **2.33×** ratio. All four runs passed the audit, covering 60,800 purchases including warmup. The eight-loop rates varied more widely. This comparison cannot establish peak capacity or the best loop count for another workload.

### Time from SIGKILL to receipt

The [recovery benchmark](cmd/faultcheck/recovery.go) isolates one paid purchase per coordinator and worker pair. Twelve pairs run concurrently against separate StepRail schemas and shared databases. Each case uses 300 fresh purchases. The processes run the engine and worker packages over loopback gRPC in one container. Each coordinator uses one decision loop and one database connection so the selected event cannot be overtaken. There is no background queue in that schema.

Every kill follows a real ledger commit. For the worker case the handler has returned but the completion RPC has yet to run. For the coordinator cases PostgreSQL is either about to commit the activity outcome at event 3 or has acknowledged that commit. The latter leaves a new decision ready for replay. The former leaves the posting task leased to its existing owner.

The supervisor starts its monotonic clock immediately before sending `SIGKILL` and stops at the first terminal gRPC receipt. This includes process exit, checking the surviving history and external effect, launching a fresh process, reconnecting, any lease wait, remaining workflow execution and observation delay. Worker polling waits 50 ms after an empty claim. The client waits 15 ms between incomplete replies. A replacement coordinator inherits the listening socket. A replacement worker connects to the surviving coordinator. Prefix and ledger checks can overlap the remaining lease wait. When no lease is pending, those checks add directly to the measured time. This measures application recovery with the databases online. It excludes container creation, outage detection and infrastructure replacement.

For cuts with a live lease, the observer queries PostgreSQL for time remaining just before the kill. This separate measurement uses the database clock. The signal and the query cannot be atomic. An expired or previously reassigned posting at that check fails the trial. The 20-second trial deadline includes setup and verification. Each raw row lists microseconds in trial order. Percentiles use the nearest rank, so p95 is the 285th smallest of 300 samples. The benchmark stops on any missed signal, timeout or failed correctness check.

| Kill point | Lease | Median lease remaining | Median recovery | p95 recovery | p99 recovery |
| --- | ---: | ---: | ---: | ---: | ---: |
| Worker after posting, before completion RPC | 100 ms | 97.656 ms | 172.740 ms | 177.380 ms | 178.724 ms |
| Worker at the same point | 3 s | 2,995.784 ms | 3,084.475 ms | 3,104.078 ms | 3,110.412 ms |
| Coordinator before committing event 3 | 3 s | 2,994.418 ms | 3,083.658 ms | 3,102.001 ms | 3,109.646 ms |
| Coordinator after committing event 3 | 3 s | No active lease | 57.121 ms | 70.871 ms | 72.813 ms |

The receipt changes what recovery can do. After event 3 commits, replay can schedule fulfillment immediately. Without that event, another worker must wait until the old claim expires and then recover the same posting from LedgerCore. A shorter lease speeds that path at the cost of more frequent heartbeats and a greater chance of redelivery during a pause. The three-second default remains unchanged.

## Measuring the write path

```sh
./scripts/test-history.sh -run '^$' -bench . -benchtime=1000x -count=5
```

The [benchmarks](internal/history/benchmark_test.go) run serially against local PostgreSQL in Docker with the task trigger enabled. `BenchmarkInsert` compares the same insert with explicit transaction commands and with autocommit. `BenchmarkPaymentHistory` writes the four events from the atomic history example using `Start`, a one-event `Append` and a two-event `Append`. Neither benchmark runs an activity. Setup and final row count checks are outside the timed loop.

Each line in the [recorded run](results/history-darwin-arm64.txt) reports the mean duration of 1,000 operations. Taking the middle of the five means gives 776,944 ns for the explicit transaction, 304,918 ns for autocommit and 2,165,917 ns for storing the four-event history. The isolated insert comparison measures the cost of extra client round trips on this machine. Network latency and disk sync times affect the result.
