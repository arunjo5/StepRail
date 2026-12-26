#!/usr/bin/env bash
# Only the engine writes to Postgres. The assertions use the database clock.
set -euo pipefail
cd "$(dirname "$0")/.."
project="steprail-timers-$(date +%s)-$$"
compose() { docker compose --progress quiet -p "$project" -f compose.yaml "$@"; }
sql() { compose exec -T postgres psql -XAtq -v ON_ERROR_STOP=1 -U engine -d engine -c "$1"; }
client() { compose exec -T coordinator /steprail "$@"; }
cleanup() {
    local code=$?
    set +e
    if (( code != 0 )); then
        compose logs --tail 20 >&2
        sql "SELECT workflow_id, seq, kind, recorded_at FROM workflow_events ORDER BY 1,2; TABLE workflow_tasks" >&2
    fi
    compose down -v --rmi local
}
trap cleanup EXIT

check() {
    if [[ "$(sql "$1")" != t ]]; then echo "FAILED: $2" >&2; exit 1; fi
}
await_event() {
    local end=$((SECONDS + 20))
    while (( SECONDS < end )); do
        if [[ "$(sql "SELECT kind FROM workflow_events WHERE workflow_id='overdue' AND seq=$1")" == "$2" ]]; then
            return
        fi
        sleep 0.1
    done
    echo "Missed $2 at event $1" >&2
    exit 1
}
kill_checked() {
    docker kill --signal KILL "$@" >/dev/null
    for id in "$@"; do
        [[ "$(docker wait "$id")" == 137 ]] || { echo "Missed SIGKILL" >&2; exit 1; }
    done
}

echo "Starting two delayed payments in a fresh cluster"
compose build -q coordinator worker
compose up -d --wait --wait-timeout 60
coordinator="$(compose ps -q coordinator)"
worker="$(compose ps -q worker)"
postgres="$(compose ps -q postgres)"
client -id future -after 16s start
client -id overdue -after 3s start
await_event 2 TimerStarted
client -id future status
client -id overdue status
deadlines="SELECT workflow_id, deadline FROM workflow_tasks WHERE seq=2 ORDER BY workflow_id"
before="$(sql "$deadlines")"
check "SELECT count(*)=2 AND min(deadline) > clock_timestamp() + interval '1 second'
       FROM workflow_tasks WHERE deadline IS NOT NULL AND seq=2" "both timers must still be in the future"

echo "Killing the coordinator, worker and PostgreSQL with both timers pending"
kill_checked "$coordinator" "$worker" "$postgres"
compose down
sleep 3
# Recreate all containers using only the persisted database volume.
compose create
compose up -d --wait --wait-timeout 60 postgres
[[ "$(sql "$deadlines")" == "$before" ]] || { echo "Deadlines changed across restart" >&2; exit 1; }
check "SELECT count(*)=2 AND bool_and((workflow_id='overdue')=(deadline < clock_timestamp()))
       FROM workflow_tasks" "expected exactly one overdue timer"
coordinator="$(compose ps -a -q coordinator)"
worker="$(compose ps -a -q worker)"
restart="$(sql 'SELECT clock_timestamp()')"
docker start "$coordinator" >/dev/null
await_event 3 TimerFired
check "SELECT recorded_at BETWEEN '$restart'::timestamptz AND '$restart'::timestamptz + interval '2 seconds'
       FROM workflow_events WHERE workflow_id='overdue' AND seq=3" "overdue timer missed startup scan"
echo "PASS: original deadlines survived and the overdue timer fired on restart"
sql "SELECT 'Milliseconds from coordinator restart request to overdue firing: ' ||
     round(extract(epoch FROM recorded_at - '$restart'::timestamptz)*1000,3)
     FROM workflow_events WHERE workflow_id='overdue' AND seq=3"

# No worker is available. Two schedules must time out, separated by 1s.
# Kill the replacement coordinator during the next 2s backoff.
await_event 10 TimerStarted
check "SELECT seq=10 AND deadline > clock_timestamp() FROM workflow_tasks WHERE workflow_id='overdue'" "missed second backoff"
echo "Two authorization attempts timed out. Killing the coordinator during backoff"
kill_checked "$coordinator"
check "SELECT seq=10 AND deadline > clock_timestamp() FROM workflow_tasks WHERE workflow_id='overdue'" "missed backoff kill"
docker start "$coordinator" "$worker" >/dev/null
client -id overdue wait
client -id future wait

# Exact histories catch a skipped retry, an unexpected extra attempt, a
# duplicate wake-up or a late result replacing a timeout.
check "WITH streams AS (
    SELECT workflow_id, string_agg(kind, ',' ORDER BY seq) AS kinds
    FROM workflow_events GROUP BY workflow_id
)
SELECT count(*)=2 AND bool_and(kinds =
    'WorkflowStarted,TimerStarted,TimerFired,' ||
    CASE WHEN workflow_id='overdue' THEN repeat('ActivityScheduled,ActivityTimedOut,TimerStarted,TimerFired,',2) ELSE '' END ||
    'ActivityScheduled,ActivityCompleted,ActivityScheduled,ActivityCompleted,WorkflowCompleted')
    AND NOT EXISTS (SELECT FROM workflow_tasks) FROM streams" "unexpected history or unfinished work"
check "SELECT array_agg(delay_ms ORDER BY seq) = ARRAY[3000,1000,2000]::bigint[]
       FROM workflow_events WHERE workflow_id='overdue' AND kind='TimerStarted'" "incorrect backoff"
check "SELECT delay_ms=16000 FROM workflow_events WHERE workflow_id='future' AND seq=2" "changed future timer"
check "SELECT count(*)=3 AND bool_and(first_scheduled_seq = CASE WHEN seq=4 THEN 0 ELSE 4 END
       AND timeout_ms=2000 AND payload::text='2500') FROM workflow_events
       WHERE workflow_id='overdue' AND kind='ActivityScheduled' AND name='authorize'" "retry identity or input changed"
echo "PASS: the 1s and 2s backoffs survived replay and all three schedules shared one activity identity"

timings="SELECT f.workflow_id, f.seq, f.kind, f.scheduled_seq,
                f.recorded_at - (s.recorded_at + greatest(s.delay_ms,s.timeout_ms)*interval '1 millisecond') AS late
         FROM workflow_events f JOIN workflow_events s
           ON f.workflow_id=s.workflow_id AND s.seq=f.seq-1
         WHERE f.kind IN ('TimerFired','ActivityTimedOut')"
echo "Lateness relative to the original database deadlines (milliseconds)"
sql "SELECT workflow_id,seq,kind,round(extract(epoch FROM late)*1000,3) FROM ($timings) t ORDER BY 1,2"
check "SELECT count(*)=6 AND bool_and(scheduled_seq=seq-1 AND late >= interval '0 seconds'
       AND ((workflow_id='overdue' AND seq=3) OR late <= interval '1 second')) FROM ($timings) t" "early, late or mismatched deadline"
echo "PASS: four timers fired once each, two attempts timed out, both payments completed"
