#!/usr/bin/env bash
# Submit once, then lose the worker during authorization and the coordinator
# during capture. The test only observes Postgres. It never edits a lease.
set -euo pipefail
cd "$(dirname "$0")/.."
project="steprail-recovery-$(date +%s)-$$"
export STEPRAIL_LEASE=1s
compose() { docker compose --progress quiet -p "$project" -f compose.yaml "$@"; }
sql() { compose exec -T postgres psql -XAtq -v ON_ERROR_STOP=1 -U engine -d engine -c "$1"; }
client() { compose exec -T coordinator /steprail -id recovery "$@"; }
victim=''
survivor=''
cleanup() {
    local code=$?
    set +e
    if (( code != 0 )); then
        compose logs --tail 20 coordinator >&2
        sql 'TABLE workflow_tasks' >&2
    fi
    for id in "$victim" "$survivor"; do
        [[ -n "$id" ]] || continue
        if (( code != 0 )); then docker logs --tail 20 "$id" >&2; fi
        docker rm -f "$id" >/dev/null
    done
    compose down -v --rmi local
}
trap cleanup EXIT

# Wait for the exact durable state. A missed claim or extra delivery fails.
await_task() {
    local end=$((SECONDS + 30))
    while (( SECONDS < end )); do
        if [[ "$(sql "SELECT 1 FROM workflow_tasks WHERE workflow_id='recovery' AND $1")" == 1 ]]; then
            return
        fi
        sleep 0.1
    done
    echo "Timed out waiting for $1" >&2
    exit 1
}

# A lease can be visible just before the worker receives the RPC response.
# Confirm both entry into the handler and a successful heartbeat on that claim.
await_running() {
    local seq=$1 worker=$2 container=$3 deadline
    local owner="seq=$seq AND worker_id='$worker' AND attempt=1"
    await_task "$owner"
    deadline="$(sql "SELECT available_at FROM workflow_tasks WHERE $owner")"
    [[ -n "$deadline" ]] || { echo "Lost the original claim" >&2; exit 1; }
    await_task "$owner AND available_at > '$deadline'::timestamptz"
    docker logs "$container" 2>&1 | grep "activity running workflow=recovery seq=$seq"
}

kill_checked() {
    docker kill --signal KILL "$1" >/dev/null
    [[ "$(docker wait "$1")" == 137 ]] || { echo "Missed SIGKILL" >&2; exit 1; }
}

echo "Starting PostgreSQL, the coordinator and a worker"
compose build -q coordinator worker
compose up -d --wait --wait-timeout 60 coordinator
victim="$(compose run -d --no-deps worker -id first -delay 1h)"
client -cents 2500 start
await_running 2 first "$victim"
survivor="$(compose run -d --no-deps worker -id second -delay 3s)"
echo "Observed a heartbeat. Killing the first worker during authorize."
kill_checked "$victim"
await_task "seq=2 AND worker_id='second' AND attempt=2"
echo "PASS: the second worker reclaimed schedule 2 on attempt 2"

await_running 4 second "$survivor"
echo "Killing the coordinator during capture"
coordinator="$(compose ps -q coordinator)"
kill_checked "$coordinator"
await_task "seq=4 AND attempt=1 AND available_at <= clock_timestamp()"
docker start "$coordinator" >/dev/null
await_task "seq=4 AND worker_id='second' AND attempt=2"
echo "PASS: the surviving worker reconnected and reclaimed schedule 4"
result="$(client wait)"
echo "$result"

# Verify the complete, ordered history and data flow, including which
# authorization produced the receipt. Terminal status alone is insufficient.
expected="$(sql "
    WITH h AS (SELECT * FROM workflow_events WHERE workflow_id='recovery')
    SELECT 'receipt_' || (auth.payload #>> '{}')
    FROM h a, h auth, h c, h capture, h terminal
    WHERE EXISTS (SELECT FROM h WHERE seq=1 AND kind='WorkflowStarted' AND name='payment'
                  AND version=1 AND payload::text='2500')
      AND a.seq=2 AND a.kind='ActivityScheduled' AND a.name='authorize' AND a.payload::text='2500'
      AND auth.seq=3 AND auth.kind='ActivityCompleted' AND auth.scheduled_seq=2
      AND c.seq=4 AND c.kind='ActivityScheduled' AND c.name='capture' AND c.payload::text=auth.payload::text
      AND capture.seq=5 AND capture.kind='ActivityCompleted' AND capture.scheduled_seq=4
      AND terminal.seq=6 AND terminal.kind='WorkflowCompleted' AND terminal.payload::text=capture.payload::text
      AND terminal.payload #>> '{}' = 'receipt_' || (auth.payload #>> '{}')
      AND (SELECT count(*) FROM h)=6 AND NOT EXISTS (SELECT FROM workflow_tasks)")"
if [[ -z "$expected" || "$result" != "{\"id\":\"recovery\",\"status\":\"completed\",\"seq\":6,\"result\":\"$expected\"}" ]]; then
    echo "Unexpected history or receipt" >&2
    exit 1
fi
echo "PASS: one submission, two SIGKILLs, six events and one accepted result per activity"
