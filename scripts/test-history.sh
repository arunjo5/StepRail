#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# Each run owns its container, port and volume, even on a shared Docker host.
project="execengine-history-$(date +%s)-$$"
compose() { docker compose --progress quiet -p "$project" -f compose.yaml "$@"; }
trap 'compose down -v' EXIT
start_postgres() {
    compose up -d --wait postgres
    local address
    address="$(compose port postgres 5432)"
    export HISTORY_TEST_DATABASE_URL="postgres://engine:engine@$address/engine?sslmode=disable"
}

echo "Starting an isolated PostgreSQL instance for history tests"
start_postgres
go version
compose exec -T postgres psql -XAt -U engine -d engine -c \
    "SELECT format('PostgreSQL %s, fsync=%s, synchronous_commit=%s',
                   current_setting('server_version'), current_setting('fsync'),
                   current_setting('synchronous_commit'))"
go test -count=1 "$@" ./...

# The replay example loses both its Go process and PostgreSQL. The independent
# storage probe must read the original history before any recovery writes.
probe=./internal/history/testdata/restart
before="$(go run "$probe" write)"
echo "Running the payment replay example with simulated activities"
go run ./examples/replay start
echo "Killing PostgreSQL and restarting with the same volume"
container="$(compose ps -q postgres)"
compose kill -s SIGKILL postgres
if [[ "$(docker wait "$container")" != 137 ]]; then
    echo "PostgreSQL did not exit from SIGKILL" >&2
    exit 1
fi
start_postgres
after="$(go run "$probe" read)"
if [[ "$before" != "$after" ]]; then
    printf 'History changed after PostgreSQL restart\nbefore: %s\nafter:  %s\n' "$before" "$after" >&2
    exit 1
fi
echo "PASS: PostgreSQL recovered the same workflow history after SIGKILL"
go run ./examples/replay resume
