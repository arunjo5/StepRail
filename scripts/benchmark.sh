#!/usr/bin/env bash
# Run the payment load test and the kill-to-receipt benchmark in separate
# disposable clusters. Only the report goes to stdout.
set -euo pipefail
cd "$(dirname "$0")/.."
mode=${1:-all}
# Repeat in reverse order to check the effect of going first. Each
# configuration gets fresh database volumes, including the two middle runs.
order=(1 8 8 1)
case "$mode" in
    all|throughput|recovery) ;;
    smoke) order=(1 8) ;;
    *) echo "usage: $0 [all|throughput|recovery|smoke]" >&2; exit 2 ;;
esac
project="steprail-bench-$(date +%s)-$$"
compose() { docker compose --progress quiet -p "$project" -f compose.yaml -f compose.ledger.yaml "$@"; }
trap 'compose down -v --rmi local >&2' EXIT
export STEPRAIL_LEASE=3s
workers=8
run_benchmark() {
    local action=$1 service settings
    for service in postgres ledgerdb; do
        local user=engine
        if [[ "$service" == ledgerdb ]]; then user=ledger; fi
        settings="$(compose exec -T "$service" psql -XAtq -v ON_ERROR_STOP=1 -U "$user" -d "$user" -c "
            SELECT format('$service version=%s fsync=%s synchronous_commit=%s full_page_writes=%s',
                current_setting('server_version'), current_setting('fsync'),
                current_setting('synchronous_commit'), current_setting('full_page_writes'))")"
        echo "$settings"
        if [[ "$settings" != *"fsync=on synchronous_commit=on full_page_writes=on" ]]; then
            echo "Benchmark requires durable PostgreSQL settings" >&2
            exit 1
        fi
    done
    if [[ "$mode" == smoke ]]; then set -- "$action" -smoke; fi
    compose run --rm -T --no-deps --entrypoint /faultcheck \
        -e LEDGER_URL=http://ledger:8080/api/v1 coordinator "$@"
}

echo "host=$(uname -sm) mode=$mode"
if [[ "$(uname -s)" == Darwin ]]; then sysctl -n machdep.cpu.brand_string; fi
docker info --format 'docker={{.ServerVersion}} arch={{.Architecture}} cpus={{.NCPU}} memory_bytes={{.MemTotal}}'
echo "ledger=$(sed -n 's/.*LedgerCore.git#//p' compose.ledger.yaml)"
compose build -q coordinator worker ledger >&2
if [[ "$mode" != recovery ]]; then
    for decisions in "${order[@]}"; do
        export STEPRAIL_DECISIONS=$decisions
        echo "coordinators=1 decisions=$decisions workers=$workers lease=$STEPRAIL_LEASE"
        compose up -d --wait --wait-timeout 90 --scale worker="$workers" worker >&2
        run_benchmark throughput
        [[ "$(compose ps -q --status running worker | wc -l)" -eq "$workers" ]] || {
            echo "Worker count changed during load" >&2
            exit 1
        }
        compose down -v >&2
    done
fi
if [[ "$mode" != throughput ]]; then
    export STEPRAIL_DECISIONS=1
    compose up -d --wait --wait-timeout 90 postgres ledger >&2
    run_benchmark recovery
fi
