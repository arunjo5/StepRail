#!/usr/bin/env bash
# Run the kill matrix and a seeded campaign in fresh, disposable databases.
set -euo pipefail
cd "$(dirname "$0")/.."
project="steprail-faults-$(date +%s)-$$"
compose() { docker compose --progress quiet -p "$project" -f compose.yaml -f compose.ledger.yaml "$@"; }
trap 'compose down -v --rmi local' EXIT
compose build -q coordinator ledger
compose up -d --wait --wait-timeout 90 postgres ledger
compose run --rm -T --no-deps --entrypoint /faultcheck \
    -e LEDGER_URL=http://ledger:8080/api/v1 coordinator "$@"
