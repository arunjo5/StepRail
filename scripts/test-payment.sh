#!/usr/bin/env bash
# All accounts, payments, receipts, balances and reconciliation go through
# LedgerCore's API. Locks only pause the isolated test DB for crash injection.
set -euo pipefail
cd "$(dirname "$0")/.."
project="steprail-payment-$(date +%s)-$$"
export STEPRAIL_LEASE=1s
compose() { docker compose --progress quiet -p "$project" -f compose.yaml -f compose.ledger.yaml "$@"; }
client() { compose exec -T coordinator /steprail -id "$id" "$@"; }
oracle() { compose exec -T coordinator /ledgercheck "$@"; }
history_sql() { compose exec -T postgres psql -XAtq -v ON_ERROR_STOP=1 -U engine -d engine -c "$1"; }
locks() { compose exec -T ledgerdb psql -XAtq -v ON_ERROR_STOP=1 -U ledger -d ledger -c "$1"; }
victim=''
gate=''
survivor=''
cleanup() {
    local code=$?
    set +e
    if (( code != 0 )); then
        compose logs --tail 16 coordinator ledger >&2
        history_sql 'SELECT workflow_id,seq,kind,name,scheduled_seq,payload FROM workflow_events ORDER BY 1,2' >&2
    fi
    for container in "$gate" "$victim" "$survivor"; do
        [[ -n "$container" ]] || continue
        if (( code != 0 )); then docker logs --tail 16 "$container" >&2; fi
        docker rm -f "$container" >/dev/null
    done
    compose down -v --rmi local
}
trap cleanup EXIT

kill_checked() {
    docker kill --signal KILL "$1" >/dev/null
    [[ "$(docker wait "$1")" == 137 ]] || { echo "Missed SIGKILL" >&2; exit 1; }
}

# Let the HTTP request reach a real commit. Kill the worker while the
# proxy holds back the entire 201, before StepRail records any outcome.
lose_receipt() {
    local op=$1 seq=$2 end=$((SECONDS+10))
    gate="$(compose run -d --name "$project-gate" --no-deps --entrypoint /ledgercheck coordinator -hold "$op" gate)"
    victim="$(compose run -d --no-deps worker -id victim -ledger "http://$project-gate:8081")"
    while (( SECONDS < end )); do
        held="$(docker logs "$gate" 2>&1 | awk -v op="$op" '$1=="holding" && $2==op {print $3}')"
        if [[ -n "$held" ]]; then
            kill_checked "$victim"
            [[ "$(history_sql "SELECT seq FROM workflow_tasks WHERE workflow_id='$id' AND name='ledger.$op'
                AND worker_id='victim' AND attempt=1")" == "$seq" ]] || { echo "Missed the response window" >&2; exit 1; }
            echo "SIGKILL worker after $op committed $held, before the response reached it"
            docker rm -f "$victim" "$gate" >/dev/null
            victim='' gate=''
            return
        fi
        sleep 0.1
    done
    echo "Missed $op commit" >&2
    exit 1
}

# A SHARE lock permits reads but blocks the first entry insert. The durable
# intent is visible through /overview while its write transaction is blocked.
block_entries() {
    compose exec -d -e PGAPPNAME=steprail-barrier ledgerdb psql -X -v ON_ERROR_STOP=1 -U ledger -d ledger \
        -c "BEGIN; LOCK TABLE entries IN SHARE MODE; SELECT pg_sleep(45); ROLLBACK;"
    local end=$((SECONDS+10))
    while (( SECONDS < end )); do
        if [[ "$(locks "SELECT 1 FROM pg_locks l JOIN pg_stat_activity a USING(pid)
            WHERE a.application_name='steprail-barrier' AND relation='entries'::regclass
            AND mode='ShareLock' AND granted")" == 1 ]]; then return; fi
        sleep 0.1
    done
    echo "Failed to acquire the test lock" >&2
    exit 1
}

wait_for_intent() {
    local end=$((SECONDS+10))
    while (( SECONDS < end )); do
        if [[ "$(locks "SELECT count(*) FROM pg_stat_activity a,pg_stat_activity b
            WHERE b.application_name='steprail-barrier' AND b.pid=ANY(pg_blocking_pids(a.pid))")" == 1 ]]; then
            intent="$(oracle pending)"
            return
        fi
        sleep 0.1
    done
    echo "Missed pending intent" >&2
    exit 1
}

unblock_entries() {
    [[ "$(locks "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE application_name='steprail-barrier'")" == t ]]
}

# Prove the first request remains live even after its caller dies. Keep
# the lock until the replacement sees in_progress and records it durably.
lose_caller() {
    kill_checked "$survivor"
    echo "SIGKILL worker while $intent is pending. Keeping LedgerCore online"
    docker rm "$survivor" >/dev/null
    survivor="$(compose run -d --no-deps worker -id retry)"
    local end=$((SECONDS+10))
    while (( SECONDS < end )); do
        if [[ "$(history_sql "SELECT 1 FROM workflow_events WHERE workflow_id='$id'
            AND kind='ActivityCompleted' AND payload->>'code'='in_progress' LIMIT 1")" == 1 ]]; then
            [[ "$(oracle pending)" == "$intent" ]]
            unblock_entries
            return
        fi
        sleep 0.1
    done
    echo "Did not observe the pending duplicate" >&2
    exit 1
}

purchase() { client -from "$from" -to "$to" -cents 2500 -sold-out="$sold" "$@"; }
scenario() {
    local id=$1 sold=$2 lost=$3 pending=$4 committed=$5 failed=$6 from to held result intent server conflict status=paid
    if [[ "$sold" == true ]]; then status=compensated; fi
    read -r from to <<<"$(oracle setup)"
    purchase start
    case "$lost" in
        post) lose_receipt post 2 ;;
        reverse) lose_receipt reverse 6 ;;
    esac
    if [[ "$pending" != none ]]; then block_entries; fi
    survivor="$(compose run -d --no-deps worker -id replacement)"
    if [[ "$pending" != none ]]; then
        wait_for_intent
        if [[ "$pending" == worker ]]; then
            lose_caller
        else
            server="$(compose ps -q ledger)"
            kill_checked "$server"
            echo "SIGKILL LedgerCore after $pending intent $intent, before entries commit"
            unblock_entries
            docker start "$server" >/dev/null
        fi
    fi
    result="$(client wait)"
    if [[ "$lost" != none ]]; then
        docker logs "$survivor" 2>&1 | grep -F "operation=$lost generation=0 transaction=$held replayed=true"
        [[ "$result" == *"$held"* ]] || { echo "Original transaction ID lost" >&2; exit 1; }
    fi
    if [[ "$pending" == worker ]]; then
        [[ "$result" == *"$intent"* ]]
        docker logs "$survivor" 2>&1 | grep -F "operation=post generation=0 transaction=$intent replayed=true"
    elif [[ "$pending" != none ]]; then
        oracle -id "$intent" failed
        # A new key is legal only after the prior key is permanently failed.
        [[ "$(history_sql "WITH observations AS (
            SELECT s.seq, s.payload->>'generation' AS gen, r.payload->>'state' AS state, r.payload->>'code' AS code
            FROM workflow_events s JOIN workflow_events r ON s.workflow_id=r.workflow_id AND s.seq=r.scheduled_seq
            WHERE s.workflow_id='$id' AND s.name='ledger.$pending'
        ) SELECT count(*) FILTER (WHERE state='failed' AND gen='0' AND code='prior_attempt_failed')=1
             AND count(*) FILTER (WHERE state='committed' AND gen='1')=1
             AND max(seq) FILTER (WHERE gen='0') < min(seq) FILTER (WHERE gen='1')
             AND bool_and(gen IN ('0','1')) FROM observations")" == t ]] || { echo "Invalid key transition" >&2; exit 1; }
        echo "PASS: recorded prior_attempt_failed before replacing the $pending key"
    fi
    [[ "$(purchase run)" == "$result" ]] || { echo "Duplicate start changed the receipt" >&2; exit 1; }
    if conflict="$(client -from "$from" -to "$to" -cents 2501 -sold-out="$sold" start 2>&1)" ||
        [[ "$conflict" != *AlreadyExists* ]]; then
        echo "Expected a conflicting amount to be rejected, got $conflict" >&2
        exit 1
    fi
    oracle -id "$id" -from "$from" -to "$to" -cents 2500 -status "$status" -committed "$committed" -failed "$failed" verify
    docker stop "$survivor" >/dev/null
    docker rm "$survivor" >/dev/null
    survivor=''
}

echo "Starting StepRail and LedgerCore with independent PostgreSQL volumes"
compose build -q coordinator worker ledger
compose up -d --wait --wait-timeout 60 coordinator ledger
# ID, sold out, lost reply, interrupted intent, cumulative commits and failures.
scenario lost-post        false post    none    1 0
scenario lost-reversal    true  reverse none    3 0
scenario pending-post     false none    post    4 1
scenario pending-reversal true  post    reverse 6 2
scenario pending-worker   false none    worker  7 2
[[ "$(history_sql 'SELECT count(*) FROM workflow_tasks')" == 0 ]]
echo "PASS: five purchases, six verified SIGKILLs, five postings, two reversals, no pending work"
